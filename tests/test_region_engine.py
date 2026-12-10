from argparse import Namespace
from collections import Counter
from concurrent.futures import CancelledError
from contextlib import ExitStack, redirect_stderr, redirect_stdout
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier, Event, Lock
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import oci
import pilot
import pilot_collect
import pilot_parallel
import pilot_regions


class RegionEngineTest(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.config = {"tenancy": "root", "region": "first"}
        self.options = {"parallel_regions": 4, "workers": 4, "services": ["test-service"]}
        self.progress = Mock()
        self.report = {}
        self.progress.for_region.side_effect = lambda i, r: self.report.setdefault(r, Mock())
        self.clients = {}
        self.stack.enter_context(patch.object(pilot_collect.oci.limits, "LimitsClient",
                                              side_effect=lambda config: self.clients[config["region"]]))
        self.stack.enter_context(patch.object(pilot_collect, "_all_pages", lambda operation, *a, **k: operation(*a, **k)))
        self.stack.enter_context(patch.object(pilot_parallel, "START_INTERVAL", 0))

    def catalog(self, region, names):
        client = self.clients[region] = Mock()
        client.list_services.return_value = [SimpleNamespace(name="test-service")]
        client.list_limit_definitions.return_value = [
            SimpleNamespace(name=name, scope_type=scope, is_resource_availability_supported=True)
            for name, scope in names]
        client.list_limit_values.return_value = [
            SimpleNamespace(name=name, scope_type=scope, value=100) for name, scope in names]
        return client

    def scan(self, regions, **options):
        return pilot_regions.collect_regions(self.config, None, regions, {**self.options, **options}, self.progress)

    def test_four_regions_can_each_run_four_calls_and_return_configured_order(self):
        together = Barrier(16, timeout=8)
        active = Counter()
        peak_by_region = Counter()
        seen = Counter()
        global_peak = 0
        lock = Lock()
        regions = ["first", "second", "third", "fourth"]
        names = [(f"count-{i}", "REGION") for i in range(8)]

        def read(region):
            nonlocal global_peak
            with lock:
                seen[region] += 1
                first_wave = seen[region] <= 4
                active[region] += 1
                peak_by_region[region] = max(peak_by_region[region], active[region])
                global_peak = max(global_peak, sum(active.values()))
            try:
                if first_wave:
                    together.wait()
                return SimpleNamespace(data=SimpleNamespace(used=2))
            finally:
                with lock:
                    active[region] -= 1

        for region in regions:
            self.catalog(region, names).get_resource_availability.side_effect = lambda *a, r=region, **k: read(r)
        rows = self.scan(regions)
        self.assertEqual(peak_by_region, dict.fromkeys(regions, 4))
        self.assertEqual(global_peak, 16)
        self.assertEqual([(r["region"], r["limit"], r["used"]) for r in rows],
                         [(region, name, 2) for region in regions for name, _ in names])
        for region in regions:
            self.report[region].complete.assert_called_once()
            self.assertEqual(len(self.report[region].complete.call_args.args[0]), 8)

    def test_eight_regions_refill_one_slot_before_first_region_finishes(self):
        regions = [f"region-{i}" for i in range(9)]
        first_eight = Barrier(8, timeout=8)
        ninth_started = Event()
        active = set()
        lock = Lock()

        def collect(config, signer, selected, *args, **kwargs):
            region, = selected
            with lock:
                active.add(region)
            try:
                if region == regions[-1]:
                    with lock:
                        # Only the second region was allowed to finish before the ninth started.
                        self.assertEqual(active, set(regions) - {regions[1]})
                else:
                    first_eight.wait()
                    if region != regions[1]:
                        self.assertTrue(ninth_started.wait(8), "the queued region must start as a slot opens")
                return [dict(region=region, scope=region, service="test-service", limit="items",
                             compartment="root", kind="service_limit")]
            finally:
                if region == regions[-1]:
                    ninth_started.set()
                with lock:
                    active.remove(region)

        with patch.object(pilot_collect, "collect_limits", side_effect=collect):
            rows = self.scan(regions, parallel_regions=8)
        self.assertEqual([row["region"] for row in rows], regions)

    def test_global_retry_and_first_complete_quota_match_serial(self):
        names = [("shared", "GLOBAL"), ("local", "REGION")]
        regions = ["first", "second", "third"]

        class Denied(Exception):
            status = 403

        def read(region, name):
            if name == "shared" and region == "first":
                raise Denied()
            return SimpleNamespace(data=SimpleNamespace(used=regions.index(region),
                                                        effective_quota_value=20 if region == "third" else None))

        for region in regions:
            self.catalog(region, names).get_resource_availability.side_effect = (
                lambda service, name, compartment, r=region, **k: read(r, name))
        serial = self.scan(regions, parallel_regions=1, compartments=["root"])
        third = self.clients["third"].get_resource_availability
        self.assertFalse(any(call.args[1] == "shared" for call in third.call_args_list))
        concurrent = self.scan(regions, compartments=["root"])
        self.assertEqual(concurrent, serial)
        winner, = [row for row in concurrent if row["region"] == "GLOBAL"]
        self.assertEqual((winner["api_region"], winner["used"]), ("second", 1))

    def test_compartment_discovery_is_shared_even_when_multiple_regions_need_a_fallback(self):
        class Denied(Exception):
            status = 403
        def read(service, name, compartment, **kwargs):
            if compartment == "root":
                raise Denied()
            return SimpleNamespace(data=SimpleNamespace(used=9))

        identity = Mock()
        identity.list_compartments.return_value = [SimpleNamespace(id="child")]
        regions = ["first", "second", "third", "fourth"]
        for region in regions:
            self.catalog(region, [("widgets", "REGION")]).get_resource_availability.side_effect = read
        with patch.object(pilot_collect.oci.identity, "IdentityClient", return_value=identity) as make:
            rows = self.scan(regions)
        make.assert_called_once_with(self.config)
        identity.list_compartments.assert_called_once()
        self.assertEqual({row["region"] for row in rows if row["compartment"] == "child"}, set(regions))

    def test_authoritative_global_prevents_later_child_fallbacks_and_spurious_gaps(self):
        class Denied(Exception):
            status = 403

        def restricted(service, name, compartment, **kwargs):
            self.assertEqual(kwargs["subscription_id"], "subscription")
            if compartment == "root":
                raise Denied()
            return SimpleNamespace(data=SimpleNamespace(used=4, effective_quota_value=10))

        regions = ["first", "second"]
        first, second = (self.catalog(r, [("shared", "GLOBAL")]) for r in regions)
        first.get_resource_availability.return_value = SimpleNamespace(data=SimpleNamespace(used=9))
        second.get_resource_availability.side_effect = restricted
        identity = Mock()
        with patch.object(pilot_collect.oci.identity, "IdentityClient", return_value=identity):
            for children in ([], [SimpleNamespace(id="child")]):
                with self.subTest(children=children):
                    identity.list_compartments.return_value = children
                    serial = self.scan(regions, parallel_regions=1, subscription_id="subscription")
                    concurrent = self.scan(regions, subscription_id="subscription")
                    self.assertEqual(concurrent, serial)
                    self.assertEqual([(r["compartment"], r["used"]) for r in concurrent], [("root", 9)])

    def test_cancellation_stops_between_native_catalog_calls(self):
        region = "first"
        context = pilot_regions._ScanContext([region])
        client = self.catalog(region, [("widgets", "REGION")])
        def definitions(*args, **kwargs):
            context.cancel()
            return []
        client.list_limit_definitions.side_effect = definitions
        with self.assertRaises(CancelledError):
            pilot_collect.collect_limits(self.config, None, [region], self.options, scan_context=context)
        client.list_limit_values.assert_not_called()
        client.get_resource_availability.assert_not_called()

    def test_cancelled_native_read_does_not_start_global_inventory(self):
        context = pilot_regions._ScanContext(["first"])
        client = self.catalog("first", [("subscribed-region-count", "GLOBAL")])
        client.list_services.return_value = [SimpleNamespace(name="regions")]
        def stop(*args, **kwargs):
            context.cancel()
            return SimpleNamespace(data=SimpleNamespace(used=None))
        client.get_resource_availability.side_effect = stop
        with patch.object(pilot_collect.oci.identity, "IdentityClient") as iam, self.assertRaises(CancelledError):
            pilot_collect.collect_limits(self.config, None, ["first"], {**self.options, "services": ["regions"]},
                                        scan_context=context)
        iam.assert_not_called()

    def test_ocir_and_email_finish_before_the_region_is_reported(self):
        regions = ["first", "second"]
        for region in regions:
            self.catalog(region, [("widgets", "REGION")]).get_resource_availability.return_value = (
                SimpleNamespace(data=SimpleNamespace(used=3)))
        def ocir(config, signer, selected, options, *, check_cancelled):
            return [dict(region=selected[0], service="ocir", status="partial")]
        def email(config, signer, selected, options, native, *, check_cancelled):
            self.assertTrue(any(row["limit"] == "widgets" and row["region"] == selected[0] for row in native))
            return [dict(region=selected[0], service="email-delivery", status="unavailable")]
        with patch.object(pilot_regions.pilot_ocir, "collect_ocir", side_effect=ocir), \
                patch.object(pilot_regions.pilot_email, "collect_email", side_effect=email):
            rows = self.scan(regions, services=[], email={"enabled": True})
        for region in regions:
            reported = self.report[region].complete.call_args.args[0]
            self.assertEqual(reported[-2:], [r for r in rows if r["region"] == region][-2:])
            self.assertEqual([r["service"] for r in reported[-2:]], ["ocir", "email-delivery"])

    def test_failure_cancels_active_readers_and_propagates_without_a_partial_result(self):
        entered = Event()
        released = Event()
        resource = Mock()
        resource.cancel.side_effect = released.set
        def collect(config, signer, region, options, report, *, scan_context, **kwargs):
            if region == ["first"]:
                with scan_context.watch(resource):
                    entered.set()
                    self.assertTrue(released.wait(5))
                    scan_context.check()
            self.assertTrue(entered.wait(5))
            raise ValueError("unexpected collector failure")
        with patch.object(pilot_collect, "collect_limits", side_effect=collect), self.assertRaisesRegex(ValueError, "unexpected"):
            self.scan(["first", "second"])
        resource.cancel.assert_called_once()
        self.assertFalse(any(r.complete.called for r in self.report.values()))


class RegionDeliveryTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        self.db = pilot.database(self.directory)
        self.addCleanup(self.db.close)
        self.principal = {"tenancy": "root", "identity": "reader"}
        self.cfg = {**pilot.settings(), "notifications": {"topic_id": "first", "region": "east"},
                    "services": ["example", "ocir"]}
        self.auth = (oci, {"tenancy": "root", "user": "reader", "region": "east"}, None)

    def row(self, region, used=95, **extra):
        return dict({"tenancy": "root", "compartment": "root", "region": region, "scope": region,
                     "service": "example", "limit": "items", "kind": "service_limit", "eligible": True,
                     "used": used, "maximum": 100, "source": "Limits.GetResourceAvailability", "status": "measured"}, **extra)

    def store(self, rows, cfg):
        pilot.store_scan(self.db, rows, cfg, self.principal, ["east", "west"], "now")

    def test_background_region_notifies_before_foreground_finishes_and_global_is_reconciled(self):
        sent = Event()
        slow_started = Event()
        messages = []

        def collect(config, signer, regions, options, progress, *, scan_context, read_state):
            region, = regions
            if region == "west":
                self.assertTrue(slow_started.wait(4))
                return [self.row("west", native_scope_type="GLOBAL")]
            slow_started.set()
            self.assertTrue(sent.wait(4), "the background OCIR alert must be published before east completes")
            read_state.confirmed_global.add(("example", "items", "root"))
            return [self.row("GLOBAL", 20, scope="root")]

        def ocir(config, signer, regions, options, **kwargs):
            return [self.row("west", kind="inventory", service="ocir")] if regions == ["west"] else []

        def publish(topic, message):
            messages.append(message.body)
            self.assertEqual(topic, "first")
            self.assertIsNone(pilot.meta(self.db, "scan"))
            sent.set()

        args = Namespace(command="scan", parallel_regions=2)
        with patch.object(pilot, "auth", return_value=self.auth), patch.object(pilot, "resolve_regions", return_value=["east", "west"]), \
                patch("pilot_collect.collect_limits", side_effect=collect), patch("pilot_ocir.collect_ocir", side_effect=ocir), \
                patch("oci.ons.NotificationDataPlaneClient") as client, redirect_stdout(StringIO()), redirect_stderr(StringIO()):
            client.return_value.publish_message.side_effect = publish
            self.assertEqual(pilot.scan(args, self.db, self.directory, self.cfg), 0)
        self.assertEqual(len(messages), 1)
        self.assertIn("ocir / items", messages[0])
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM observations").fetchone()[0], 2)
        self.assertEqual(self.db.execute("SELECT level, sent IS NOT NULL FROM events").fetchall(), [("Critical", 1)])

    def test_serial_interruption_keeps_checkpoint_and_retries_pending_event(self):
        first_attempt = Event()

        def collect(config, signer, regions, *args, **kwargs):
            if regions == ["east"]:
                return [self.row("east")]
            self.assertTrue(first_attempt.wait(4))
            raise KeyboardInterrupt()

        def unavailable(*args):
            first_attempt.set()
            raise RuntimeError("notifications unavailable")

        cfg = dict(self.cfg, services=["example"])
        with patch.object(pilot, "auth", return_value=self.auth), patch.object(pilot, "resolve_regions", return_value=["east", "west"]), \
                patch("pilot_collect.collect_limits", side_effect=collect), patch("oci.ons.NotificationDataPlaneClient") as client, \
                redirect_stdout(StringIO()), redirect_stderr(StringIO()):
            client.return_value.publish_message.side_effect = unavailable
            with self.assertRaises(KeyboardInterrupt):
                pilot.scan(Namespace(command="scan"), self.db, self.directory, cfg)
        self.assertEqual(pilot.meta(self.db, "principal"), self.principal)
        self.assertIsNone(pilot.meta(self.db, "scan"))
        self.assertEqual(self.db.execute("SELECT level,sent FROM events").fetchall(), [("Critical", None)])
        with self.assertRaises(ValueError):
            pilot.record_region_alerts(self.db, [], cfg, dict(self.principal, identity="different-reader"))

        with patch("oci.ons.NotificationDataPlaneClient") as client:
            pilot.record_region_alerts(self.db, [self.row("east")], cfg, self.principal)
            pilot.publish_pending(self.db, cfg, self.auth[1], None)
            self.store([self.row("east")], cfg)
            pilot.publish_pending(self.db, cfg, self.auth[1], None)
            client.return_value.publish_message.assert_called_once()
        self.assertEqual(self.db.execute("SELECT level,sent IS NOT NULL FROM events").fetchall(), [("Critical", 1)])

    def test_topic_switch_survives_interruption_without_reannouncing_processed_regions(self):
        rows = [self.row("east"), self.row("west")]
        self.store(rows, self.cfg)
        second = dict(self.cfg, notifications={"topic_id": "second", "region": "east"})
        pilot.record_region_alerts(self.db, [rows[1]], second, self.principal)
        # Reopen the same persisted state, as a new process would after an interruption.
        other = pilot.database(self.directory)
        try:
            pilot.record_region_alerts(other, [rows[1]], second, self.principal)
            pilot.record_region_alerts(other, [rows[0]], second, self.principal)
        finally:
            other.close()
        self.store(rows, second)
        self.assertEqual(self.db.execute("SELECT topic, COUNT(*) FROM events GROUP BY topic").fetchall(),
                         [(None, 2), ("second", 2)])

    def test_digest_waits_for_scan_completion_and_ignores_unchanged_alerts(self):
        cfg = dict(self.cfg, services=["example"], notifications=dict(self.cfg["notifications"], delivery_mode="per_scan"))
        interrupted = True

        def collect(config, signer, regions, *args, **kwargs):
            region, = regions
            if interrupted and region == "west":
                raise KeyboardInterrupt
            return [self.row(region, 83 if region == "west" else 95)]

        def publish(topic, message, **kwargs):
            self.assertEqual(topic, "first")
            self.assertEqual(pilot.meta(self.db, "scan")["regions"], ["east", "west"])
            self.assertTrue((self.directory / "dashboard.html").is_file())
            self.assertIn("east: 1 Critical", message.body)
            self.assertIn("west: 1 Warning", message.body)
            self.assertIn("example / items", message.body)
            self.assertEqual(message.title, "OCI limits | Scan digest")

        with patch.object(pilot, "auth", return_value=self.auth), patch.object(pilot, "resolve_regions", return_value=["east", "west"]), \
                patch("pilot_collect.collect_limits", side_effect=collect), patch("oci.ons.NotificationDataPlaneClient") as client, \
                redirect_stdout(StringIO()), redirect_stderr(StringIO()):
            send = client.return_value.publish_message
            send.side_effect = publish
            with self.assertRaises(KeyboardInterrupt):
                pilot.scan(Namespace(command="scan"), self.db, self.directory, cfg)
            send.assert_not_called()
            self.assertEqual(self.db.execute("SELECT COUNT(*) FROM events").fetchone()[0], 0)
            interrupted = False
            for concurrency in (2, 1):
                self.assertEqual(pilot.scan(Namespace(command="scan", parallel_regions=concurrency),
                                            self.db, self.directory, cfg), 0)
            send.assert_called_once()
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM events WHERE sent IS NOT NULL").fetchone()[0], 2)

    def test_failed_digest_retries_together_with_new_changes_across_mode_switches(self):
        cfg = dict(self.cfg, notifications=dict(self.cfg["notifications"], delivery_mode="per_scan"))
        rows = [self.row("east", 85), self.row("west"), self.row("north")]
        self.store(rows, self.cfg)
        self.store(rows, cfg)
        with patch("oci.ons.NotificationDataPlaneClient") as client:
            send = client.return_value.publish_message
            send.side_effect = [RuntimeError("offline"), None]
            with self.assertRaises(RuntimeError):
                pilot.publish_pending(self.db, cfg, self.auth[1], None)
            self.assertEqual(self.db.execute("SELECT COUNT(*) FROM events WHERE sent IS NULL").fetchone()[0], 3)
            # West drops out of the latest scan, but its queued change still belongs in this digest.
            latest = [self.row("east", 50), self.row("north")]
            self.store(latest, cfg)
            pilot.publish_pending(self.db, cfg, self.auth[1], None)
            self.assertIn("west: 1 Critical", send.call_args.args[1].body)
            self.assertIn("east: 1 Warning, 1 Recovered", send.call_args.args[1].body)
            self.store(latest, self.cfg)
            pilot.publish_pending(self.db, self.cfg, self.auth[1], None)
            self.assertEqual(send.call_count, 2)
        self.assertEqual(self.db.execute("SELECT COUNT(*), COUNT(sent) FROM events").fetchone(), (4, 4))


if __name__ == "__main__":
    unittest.main()
