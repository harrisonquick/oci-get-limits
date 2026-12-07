import argparse
from contextlib import closing, redirect_stdout
from io import StringIO
import json
from pathlib import Path
import re
import shlex
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import pilot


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
        self.assertEqual(len(self.events()), 4)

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
                        {"ocir":{"complete_region_inventory":True}}, {"thresholds":{"warn_percent":95}}):
            path.write_text(json.dumps(invalid))
            with self.assertRaises(ValueError):
                pilot.settings(path)
