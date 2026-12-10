import argparse
from contextlib import closing, redirect_stderr, redirect_stdout
from io import StringIO
import json
from pathlib import Path
import re
import shlex
import sqlite3
import subprocess
import tempfile
import threading
import unittest
from unittest.mock import patch

import pilot
import pilot_requests


class PilotTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name)
        self.db = pilot.database(self.directory)
        self.addCleanup(self.db.close)
        self.principal = {"identity": "reader", "tenancy": "test"}
        self.row = dict(tenancy="test", service="compute", limit="standard-e5-core-count",
                        region="region-1", scope="domain-1", compartment="test",
                        kind="service_limit", status="measured", eligible=True,
                        source="test SDK", used=82, maximum=100)
        self.cfg = pilot.settings()

    def store(self, *rows, time="2030-02-01T00:00:00+00:00"):
        pilot.store_scan(self.db, rows, self.cfg, self.principal, ["region-1"], time)

    def events(self):
        return self.db.execute("SELECT level FROM events ORDER BY seq").fetchall()

    def test_transition_and_recovery_ignore_gaps(self):
        for value in (82, 85, None, 93, 95, 79, 70):
            self.store(dict(self.row, used=value, status="measured" if value is not None else "partial"))
        self.assertEqual(self.events(), [("Warning",), ("Critical",), ("Recovered",)])

    def test_wrong_identity_atomicity_and_duplicate_keys(self):
        self.store(self.row)
        before = self.db.execute("SELECT data FROM observations").fetchone()
        with self.assertRaises(ValueError):
            pilot.store_scan(self.db, [], self.cfg, {"identity":"other"}, [], "now")
        with self.assertRaises(ValueError):
            self.store(dict(self.row, used=99), self.row)
        self.assertEqual(self.db.execute("SELECT data FROM observations").fetchone(), before)
        self.assertEqual(self.events(), [("Warning",)])

    def test_alert_publisher_retries_only_pending_events(self):
        self.store(self.row)
        self.cfg["notifications"] = {"region":"example", "topic_id":"topic"}
        self.store(self.row)
        self.store(self.row)
        with patch("oci.ons.NotificationDataPlaneClient") as factory:
            fn = factory.return_value.publish_message
            fn.side_effect = [RuntimeError("offline"), None]
            with self.assertRaises(RuntimeError):
                pilot.publish_pending(self.db, self.cfg, {}, None)
            pilot.publish_pending(self.db, self.cfg, {}, None)
            pilot.publish_pending(self.db, self.cfg, {}, None)
            self.assertEqual(fn.call_count, 2)
            self.assertIn("Event: 2", fn.call_args.args[1].body)
        self.assertEqual(self.events(), [("Warning",), ("Warning",)])

    def test_threshold_precedence_and_zero(self):
        cfg = self.cfg
        cfg["rules"].extend([{"service":"compute","warn_remaining":25},
                             {"service":"compute","region":"region-1","warn_percent":65}])
        rule = pilot.policy_for(self.row, cfg)
        self.assertEqual(pilot.classify(dict(self.row, used=68), rule)[0], "Warning")
        self.assertEqual(pilot.classify(dict(self.row, used=1, maximum=0), rule)[0], "Critical")
        self.assertEqual(pilot.classify(dict(self.row, used=0, maximum=0), rule)[0], "No allocation")
        self.assertEqual(pilot.classify(dict(self.row, used=10, maximum=11),
            dict(rule, warn_percent=95, critical_percent=99, warn_remaining=1))[0], "Warning")
        self.assertEqual(pilot.classify(dict(self.row, status="partial"), rule)[0], "Coverage")

    def test_only_documented_resource_limits_leave_the_alert_queue(self):
        cases = [
            ("vcn", "internet-gateway-count", "inventory", False, "Fixed"),
            ("vcn", "nat-gateway-count", "inventory", False, "Critical"),
            ("container-engine", "cluster-count", "service_limit", True, "Fixed"),
            ("container-engine", "enhanced-cluster-count", "service_limit", True, "Critical"),
            ("identity", "policy-statements-per-compartment-chain-count", "inventory", False, "Fixed"),
            ("identity", "policy-statements-per-compartment-hierarchy", "inventory", False, "Fixed"),
            ("vcn", "internet-gateway-count", "compartment_quota", False, "Critical"),
            ("another-service", "cluster-count", "service_limit", False, "Critical"),
        ]
        rows = [dict(self.row, service=service, limit=limit, kind=kind, eligible=eligible,
                     status="partial" if kind == "inventory" else "measured",
                     lower_bound=kind == "inventory", used=1, maximum=1)
                for service, limit, kind, eligible, _ in cases]
        self.store(*rows)
        by_id = {i: json.loads(raw) for i, raw in self.db.execute("SELECT id,data FROM observations")}
        alerted = {i for i, in self.db.execute("SELECT id FROM events")}
        for row, case in zip(rows, cases):
            with self.subTest(case=case):
                identifier = pilot.row_id(row)
                result = by_id[identifier]
                fixed = case[-1] == "Fixed"
                self.assertEqual(result["level"], case[-1])
                self.assertEqual(bool(result.get("fixed_limit")), fixed)
                self.assertEqual(result["eligible"], row["eligible"] and not fixed)
                self.assertEqual(identifier in alerted, not fixed)

    def test_saved_legacy_dashboard_renders_fixed_limits_without_changing_history_or_rows(self):
        fixed = dict(self.row, service="container-engine", limit="cluster-count", used=99)
        self.cfg["notifications"] = {"topic_id": "topic", "region": "example"}
        with patch.dict(pilot_requests.FIXED_LIMITS, clear=True):
            self.store(fixed)
        changes = self.db.total_changes
        stored, = self.db.execute("SELECT data FROM observations").fetchone()
        self.assertEqual(json.loads(stored)["level"], "Critical")
        self.assertNotIn("fixed_limit", json.loads(stored))
        html = pilot.dashboard(self.db, self.directory).read_text()
        snapshot = json.loads(re.search(r'<script type="application/json" id="snapshot">(.*?)</script>', html, re.S)[1])
        row, = snapshot["rows"]
        self.assertEqual((row["level"], row["percent"], row["remaining"], row["eligible"]), ("Fixed", 99, 1, False))
        self.assertTrue(row["fixed_limit_note"])
        self.assertTrue(row["fixed_limit_url"].startswith("https://docs.oracle.com/"))
        self.assertEqual([event["level"] for event in snapshot["events"]], ["Critical"])
        self.assertEqual(self.db.total_changes, changes)
        self.assertEqual(self.db.execute("SELECT data FROM observations").fetchone(), (stored,))

    def test_legacy_pending_fixed_alerts_are_suppressed_without_erasing_other_events(self):
        fixed = dict(self.row, service="vcn", limit="internet-gateway-count", kind="inventory",
                     eligible=False, lower_bound=True, status="partial", used=1, maximum=1)
        nat = dict(fixed, limit="nat-gateway-count")
        self.cfg["notifications"] = {"topic_id": "topic", "region": "example"}
        with patch.dict(pilot_requests.FIXED_LIMITS, clear=True):
            self.store(fixed, nat)
        with patch("oci.ons.NotificationDataPlaneClient") as factory:
            pilot.publish_pending(self.db, self.cfg, {}, None)
            self.store(fixed, nat)
            pilot.publish_pending(self.db, self.cfg, {}, None)
            send = factory.return_value.publish_message
            send.assert_called_once()
            self.assertIn("nat-gateway-count", send.call_args.args[1].body)
        self.assertEqual(self.events(), [("Critical",), ("Critical",)])
        self.assertEqual(self.db.execute("SELECT id,topic,sent IS NOT NULL FROM events ORDER BY seq").fetchall(),
                         [(pilot.row_id(fixed), None, 0), (pilot.row_id(nat), "topic", 1)])

    def test_scan_suppresses_old_pending_fixed_event_before_removing_observation(self):
        fixed = dict(self.row, service="container-engine", limit="cluster-count", used=99)
        self.cfg["notifications"] = {"topic_id": "topic", "region": "example"}
        with patch.dict(pilot_requests.FIXED_LIMITS, clear=True):
            self.store(fixed)
        self.store()
        self.assertEqual(self.db.execute("SELECT count(*) FROM observations").fetchone(), (0,))
        with patch("oci.ons.NotificationDataPlaneClient") as factory:
            pilot.publish_pending(self.db, self.cfg, {}, None)
            factory.return_value.publish_message.assert_not_called()
        self.assertEqual(self.db.execute("SELECT level,topic,sent FROM events").fetchall(), [("Critical", None, None)])

    def test_lost_service_preserves_gap_without_republishing_old_usage(self):
        self.store(self.row)
        self.store(dict(self.row, limit="list-limit-values", status="error", kind="coverage", used=None, maximum=None))
        data = json.loads(self.db.execute("SELECT data FROM observations WHERE id=?", (pilot.row_id(self.row),)).fetchone()[0])
        self.assertEqual((data["status"], data["used"], data["eligible"]), ("stale", None, False))
        self.store(self.row)
        self.assertEqual(self.events(), [("Warning",)])

    def test_public_dashboard_embeds_untrusted_source_text_safely(self):
        self.store(dict(self.row, note="</script><img src=x>"))
        report = pilot.dashboard(self.db, self.directory).read_text()
        self.assertNotIn("</script><img", report)
        self.assertIn(r"\u003c/script>", report)

    def test_dashboard_draft_uses_its_own_state_directory(self):
        state = self.directory / "operator's scan"
        observation = dict(self.row, scope_type="AD", availability_domain=self.row["scope"])
        with closing(pilot.database(state)) as conn:
            pilot.store_scan(conn, [observation], self.cfg, self.principal, ["region-1"], pilot.utc_now())
            html = pilot.dashboard(conn, state).read_text()
            snapshot = re.search(r'<script type="application/json" id="snapshot">(.*?)</script>', html, re.S)
            data = json.loads(snapshot.group(1))
            observation_id = data["rows"][0]["id"]
            prefix = shlex.split(data["draft_command"])
            result = subprocess.run(
                [*prefix, observation_id, "--total", "120", "--reason", "Planned expansion"],
                cwd=self.directory, capture_output=True, text=True,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            saved = conn.execute("SELECT id, state, remote_id FROM increase_drafts").fetchall()
            self.assertEqual(saved, [(result.stdout.strip(), "draft", None)])

    def test_offline_cli_demo_repeatable(self):
        with redirect_stdout(StringIO()):
            for action in ("demo", "demo", "dashboard"):
                self.assertEqual(pilot.main(["--state-dir", str(self.directory), action]), 0)
        self.assertTrue((self.directory / "dashboard.html").is_file())
        self.assertEqual(len(self.events()), 6)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM events WHERE request_path='manual'").fetchone()[0], 1)

    def test_quick_uses_only_selected_services_and_first_region(self):
        config = {"region": "profile-region", "tenancy": "root"}
        scoped = dict(self.cfg, services=["database", "ocir"], regions=["first", "second"],
                      compartments=["child-1", "child-2"], subscription_id="subscription",
                      notifications={"topic_id": "topic", "region": "notifier"})
        quick = pilot.quick_scan_settings(scoped, config)
        self.assertEqual(quick, {**scoped, "regions": ["first"], "services": ["ocir"]})
        self.assertEqual(scoped["regions"], ["first", "second"])
        self.assertEqual(scoped["services"], ["database", "ocir"])
        disabled = dict(self.cfg, ocir={"enabled": False})
        self.assertEqual(pilot.quick_scan_settings(disabled, config)["services"], ["vcn"])
        for cfg in (dict(self.cfg, services=["database"]), dict(disabled, services=["ocir"])):
            with self.assertRaisesRegex(ValueError, "vcn or enabled ocir"):
                pilot.quick_scan_settings(cfg, config)

    def test_quick_cli_collects_one_region_and_uses_separate_state(self):
        import oci
        import pilot_collect
        import pilot_ocir
        config = {"tenancy": "root", "user": "reader", "region": "profile-region"}
        with patch.object(pilot, "DEFAULT_DIR", self.directory), \
             patch.object(pilot, "auth", return_value=(oci, config, None)), \
             patch.object(oci.identity, "IdentityClient") as discovery, \
             patch.object(pilot_collect, "collect_limits", return_value=[]) as limits, \
             patch.object(pilot_ocir, "collect_ocir", return_value=[]) as ocir, \
             redirect_stdout(StringIO()), redirect_stderr(StringIO()):
            path = self.directory / "options.json"
            path.write_text('{"workers": 2}')
            for flags, after, output, workers in (([], [], self.directory / "quick", 4),
                    (["--config", str(path)], [], self.directory / "quick", 2),
                    (["--config", str(path), "--state-dir", str(self.directory / "custom")],
                     ["--workers", "1"], self.directory / "custom", 1)):
                self.assertEqual(pilot.main([*flags, "scan", "--quick", *after]), 0)
                self.assertTrue((output / "dashboard.html").is_file())
                for collector in (limits, ocir):
                    _, _, regions, cfg = collector.call_args.args[:4]
                    self.assertEqual(regions, ["profile-region"])
                    self.assertEqual(cfg["services"], ["vcn", "ocir"])
                    self.assertEqual(cfg["workers"], workers)
                    self.assertEqual(cfg["compartments"], ["root"])
            discovery.assert_not_called()
            self.assertFalse((self.directory / "dashboard.html").exists())

    def test_slow_stage_reports_to_stderr_until_interrupted(self):
        heard = threading.Event()

        class Capture(StringIO):
            def write(self, text):
                count = super().write(text)
                if text.startswith("Still working"):
                    heard.set()
                return count

        with patch.object(pilot, "HEARTBEAT_SECONDS", 0.01), redirect_stderr(Capture()) as err, \
             redirect_stdout(StringIO()) as out:
            with self.assertRaises(KeyboardInterrupt), pilot.scan_progress(True) as progress:
                progress("Reading service usage")
                self.assertTrue(heard.wait(5))
                raise KeyboardInterrupt
            self.assertTrue(err.getvalue().startswith("Reading service usage"))
            self.assertEqual(out.getvalue(), "")
            self.assertFalse(any(t.name == "scan-progress" for t in threading.enumerate()))

    def test_cli_selects_region_concurrency_and_writes_dashboard(self):
        import oci
        from pilot_regions import collect_regions
        regions = ["east", "west", "north", "south", "a", "b", "c", "d"]
        profile = {"tenancy": "test", "user": "reader", "region": "east"}
        path = self.directory / "settings.json"
        path.write_text(json.dumps({"regions": [" east", *regions], "parallel_regions": 8, "workers": 3}))
        with patch.object(pilot, "auth", return_value=(oci, profile, None)), \
             patch("pilot_regions.collect_regions", autospec=collect_regions, return_value=[]) as scan_regions:
            for flags, active, workers in (([], 8, 3), (["--parallel-regions", "8", "--workers", "4"], 8, 4),
                                            (["--parallel-regions", "4"], 4, 3),
                                            (["--parallel-regions", "1"], 1, 3)):
                with self.subTest(flags=flags), redirect_stdout(StringIO()), redirect_stderr(StringIO()) as progress:
                    result = pilot.main(["--config", str(path), "--state-dir", str(self.directory), "scan", *flags])
                    self.assertEqual(result, 0)
                    _, _, scope, cfg, _ = scan_regions.call_args.args
                    self.assertEqual((scope, cfg["parallel_regions"], cfg["workers"]), (regions, active, workers))
                    self.assertIn(f"up to {active * workers} concurrent reads", progress.getvalue())
                    self.assertTrue((self.directory / "dashboard.html").is_file())

    def test_interrupted_scan_reports_exit_130(self):
        for action in ("scan", "demo"):
            with patch.object(pilot, "scan", side_effect=KeyboardInterrupt), redirect_stderr(StringIO()) as err:
                self.assertEqual(pilot.main(["--state-dir", str(self.directory), action]), 130)
                self.assertIn("Scan interrupted.", err.getvalue())

    def test_interrupted_regional_scan_keeps_last_snapshot_and_reports_throttles(self):
        import oci
        self.store(self.row)
        profile = {"tenancy": "test", "region": "east", "user": "reader"}
        saved = pilot.meta(self.db, "scan")

        def interrupt(config, signer, regions, cfg, progress):
            progress.for_region(1, regions[1]).record_429()
            raise KeyboardInterrupt

        with patch.object(pilot, "auth", return_value=(oci, profile, None)), \
             patch.object(pilot, "resolve_regions", return_value=["east", "west"]), \
             patch("pilot_regions.collect_regions", side_effect=interrupt), \
             patch.object(pilot, "prepare_configured_drafts") as drafts, \
             patch.object(pilot, "publish_pending") as publish, redirect_stderr(StringIO()) as err:
            result = pilot.main(["--state-dir", str(self.directory), "scan", "--parallel-regions", "4"])
            self.assertEqual(result, 130)
            self.assertIn("1 HTTP 429", err.getvalue())
            self.assertIn("in west", err.getvalue())
            self.assertEqual(pilot.meta(self.db, "scan"), saved)
            drafts.assert_not_called()
            publish.assert_not_called()

    def test_scan_prepares_only_one_local_draft_after_region_discovery_denial(self):
        import oci
        import pilot_collect
        import pilot_ocir
        args = argparse.Namespace(command="scan")
        cfg = self.cfg
        cfg["rules"].append({"service":"compute", "draft":{"total":128, "reason":"Capacity for rollout"}})
        observation = dict(self.row, scope_type="AD", availability_domain=self.row["scope"], api_region="region-1")
        loaded = (oci, {"tenancy":"test", "user":"reader", "region":"region-1"}, None)
        with patch.object(pilot, "auth", return_value=loaded), patch.object(pilot, "resolve_regions", side_effect=PermissionError), \
             patch.object(pilot_collect, "collect_limits", return_value=[observation]), \
             patch.object(pilot_ocir, "collect_ocir", return_value=[]), \
             patch.object(oci.limits_increase, "LimitsIncreaseClient") as write_client, redirect_stdout(StringIO()):
            for _ in range(2):
                self.assertEqual(pilot.scan(args, self.db, self.directory, cfg), 2)
            write_client.assert_not_called()
        drafts = self.db.execute("SELECT state,draft FROM increase_drafts").fetchall()
        self.assertEqual(len(drafts), 1)
        self.assertEqual((drafts[0][0], json.loads(drafts[0][1])["total"]), ("draft", 128))
        html = (self.directory / "dashboard.html").read_text()
        self.assertIn("Region discovery failed", html)
        self.assertIn('"requests":[{', html)

    def test_settings_reject_ambiguous_options(self):
        path = self.directory / "config.json"
        for invalid in ({"rules":[{"typo":1}]}, {"regions":[]}, {"notifications":{"topic_id":"topic"}},
                        {"ocir":{"complete_region_inventory":True}}, {"thresholds":{"warn_percent":95}},
                        {"parallel_regions": 0}, {"parallel_regions": 9}, {"parallel_regions": True},
                        {"parallel_regions": 2.5}, {"parallel_regions": "4"},
                        {"workers": 0}, {"workers": 9}, {"workers": True}, {"workers": 1.5}, {"workers": "2"}):
            path.write_text(json.dumps(invalid))
            with self.assertRaises(ValueError):
                pilot.settings(path)

    def test_notification_delivery_modes(self):
        path = self.directory / "config.json"
        topic = {"topic_id": "topic", "region": "test"}
        for mode in ("per_region", "per_scan", "typo", None, []):
            path.write_text(json.dumps({"notifications": dict(topic, delivery_mode=mode)}))
            with self.subTest(mode=mode):
                if mode in ("per_region", "per_scan"):
                    self.assertEqual(pilot.settings(path)["notifications"]["delivery_mode"], mode)
                else:
                    with self.assertRaisesRegex(ValueError, "delivery_mode"):
                        pilot.settings(path)

    def test_digest_fits_one_message_with_many_regions_and_multibyte_names(self):
        label = "界" * 500
        events = [(i, "Critical", f"Critical | service / {label}\nScope: region-{i}-{label} / AD") for i in range(150)]
        body = pilot.digest_body(events)
        self.assertLess(len(body.encode("utf-8")), 64 * 1024)
        self.assertIn("150 Critical", body)
        self.assertIn("86 other regions", body)
        self.assertIn("6 of 150", body)
        self.assertIn("Alert history", body)

    def test_filter_digest_preserves_history_and_only_publishes_eligible_changes(self):
        tenant = "ocid1.tenancy.oc1..example"
        region = "us-ashburn-1"
        native = dict(self.row, tenancy=tenant, compartment=tenant, region=region, scope=region, scope_type="REGION")
        nat = dict(native, service="vcn", limit="nat-gateway-count", scope_type="PER_VCN", scope="example-vcn",
                   kind="inventory", eligible=False, lower_bound=True, status="partial", used=1, maximum=1)
        topic = {"topic_id": "topic", "region": region, "delivery_mode": "per_scan", "requestable_only": True}
        self.cfg["notifications"] = topic
        self.principal = {"tenancy": tenant, "identity": "reader"}
        with patch("oci.ons.NotificationDataPlaneClient") as ons:
            self.store(nat)
            pilot.publish_pending(self.db, self.cfg, {}, None)
            ons.assert_not_called()
            self.store(native, nat)
            pilot.publish_pending(self.db, self.cfg, {}, None)
            send = ons.return_value.publish_message
            send.assert_called_once()
            body = send.call_args.args[1].body
            self.assertIn(native["limit"], body)
            self.assertNotIn("nat-gateway", body)
            self.assertIn("1 total", body)
            # Turning the filter off keeps a previously local event local. The next
            # threshold transition still carries the documented manual route.
            topic["requestable_only"] = False
            healthy_nat = dict(nat, status="measured", lower_bound=False, used=0)
            self.store(native, healthy_nat)
            pilot.publish_pending(self.db, self.cfg, {}, None)
            self.assertEqual(send.call_count, 2)
            self.assertIn("nat-gateway-count", send.call_args.args[1].body)
            self.assertIn("manually", send.call_args.args[1].body)
        html = pilot.dashboard(self.db, self.directory).read_text()
        snapshot = json.loads(re.search(r'<script type="application/json" id="snapshot">(.*?)</script>', html, re.S)[1])
        paths = {r["limit"]:r for r in snapshot["rows"]}
        self.assertEqual(paths[native["limit"]]["request_path"], "pilot")
        self.assertIn("NATgateway", paths[nat["limit"]]["manual_request_url"])
        self.assertEqual([(e["request_path"], e["delivery"]) for e in snapshot["events"]],
                         [("manual", "Published"), ("pilot", "Published"), ("manual", "Local")])

    def test_legacy_pending_digest_uses_only_event_time_evidence(self):
        directory = self.directory / "legacy"
        directory.mkdir()
        tenancy = "ocid1.tenancy.oc1..example"
        region = "us-ashburn-1"
        observation = dict(self.row, tenancy=tenancy, compartment=tenancy, scope_type="REGION", scope=region,
                           region=region, level="Warning", observed_at="current")
        with closing(sqlite3.connect(directory / "state.sqlite3")) as old, old:
            old.executescript("""
                CREATE TABLE observations(id TEXT PRIMARY KEY,data TEXT NOT NULL);
                CREATE TABLE events(seq INTEGER PRIMARY KEY,id TEXT NOT NULL,happened TEXT NOT NULL,
                    level TEXT NOT NULL,body TEXT NOT NULL,topic TEXT,topic_region TEXT,sent TEXT);
            """)
            old.execute("INSERT INTO observations VALUES (?,?)", ("native", json.dumps(observation)))
            for happened in ("older", "current"):
                old.execute("INSERT INTO events(id,happened,level,body,topic,topic_region) VALUES (?,?,?,?,?,?)",
                            ("native", happened, "Warning", f"Warning | compute / {happened}", "topic", region))
            capped = dict(observation, limit="quota-constrained")
            quota = dict(capped, kind="compartment_quota", eligible=False, maximum=50)
            for row in (capped, quota):
                old.execute("INSERT INTO observations VALUES (?,?)", (pilot.row_id(row), json.dumps(row)))
            old.execute("INSERT INTO events(id,happened,level,body,topic,topic_region) VALUES (?,?,?,?,?,?)",
                        (pilot.row_id(capped), "current", "Warning", "Warning | compute / quota-constrained", "topic", region))
        self.cfg["notifications"] = {"topic_id":"topic", "region":region, "delivery_mode":"per_scan", "requestable_only":True}
        with closing(pilot.database(directory)) as migrated, patch("oci.ons.NotificationDataPlaneClient") as ons:
            pilot.publish_pending(migrated, self.cfg, {}, None)
            self.assertIn("compute / current", ons.return_value.publish_message.call_args.args[1].body)
            self.assertNotIn("compute / older", ons.return_value.publish_message.call_args.args[1].body)
            self.assertEqual(migrated.execute("SELECT request_path,sent IS NOT NULL FROM events ORDER BY seq").fetchall(),
                             [(None, 0), ("pilot", 1), ("unavailable", 0)])
            self.cfg["notifications"]["requestable_only"] = False
            pilot.publish_pending(migrated, self.cfg, {}, None)
            ons.return_value.publish_message.assert_called_once()

    def test_requestable_only_requires_boolean_and_digest_delivery(self):
        path = self.directory / "config.json"
        topic = {"topic_id":"topic", "region":"us-ashburn-1"}
        for mode, setting in (("per_region", True), ("per_scan", "false"), ("per_scan", 1)):
            with self.subTest(mode=mode, setting=setting):
                path.write_text(json.dumps({"notifications":dict(topic, delivery_mode=mode, requestable_only=setting)}))
                with self.assertRaisesRegex(ValueError, "requestable_only"):
                    pilot.settings(path)
        path.write_text(json.dumps({"notifications":dict(topic, delivery_mode="per_scan", requestable_only=True)}))
        self.assertIs(pilot.settings(path)["notifications"]["requestable_only"], True)
