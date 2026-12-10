from collections import Counter
from concurrent.futures import CancelledError
from contextlib import ExitStack
from threading import Barrier, Event, Lock
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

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


if __name__ == "__main__":
    unittest.main()
