"""Exercise both user-facing reporting paths with the same synthetic SDK responses."""
from contextlib import ExitStack, redirect_stderr, redirect_stdout
import csv
from io import StringIO
import json
from pathlib import Path
import re
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import oci
import pilot


def response(data, next_page=None):
    headers = {"opc-next-page": next_page} if next_page else {}
    return oci.response.Response(200, headers, data, None)


class InventoryIntegrationTest(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.work = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        self.state = self.work / "state"
        self.profile = {"tenancy": "tenant", "user": "reader", "region": "east"}
        self.options = {
            "services": ["streaming"], "regions": ["east"], "compartments": ["tenant"],
            "rules": [{"service": "streaming", "limit": "message-retention",
                       "warn_percent": 80, "critical_percent": 95,
                       "draft": {"total": 14, "reason": "Expected demand"}}],
        }
        self.stack.enter_context(patch.object(oci.config, "from_file", return_value=self.profile))
        # Use the real SDK paginator; each synthetic SDK call should run exactly once.
        self.stack.enter_context(patch.object(oci.retry.DEFAULT_RETRY_STRATEGY, "make_retrying_call",
                                              side_effect=lambda operation, *a, **kw: operation(*a, **kw)))
        self.identity = self.stack.enter_context(patch.object(oci.identity, "IdentityClient")).return_value
        self.identity.list_compartments.return_value = response([])
        self.limits = self.stack.enter_context(patch.object(oci.limits, "LimitsClient")).return_value
        self.admin = self.stack.enter_context(patch.object(oci.streaming, "StreamAdminClient"))
        self.writer = self.stack.enter_context(patch.object(oci.limits_increase, "LimitsIncreaseClient"))
        self.limits.list_services.return_value = response([SimpleNamespace(name="streaming")])
        self.catalog("REGION", True)
        self.limits.get_resource_availability.return_value = response(
            SimpleNamespace(used=3, fractional_usage=None, effective_quota_value=None))
        self.retention = {"short-stream": 48, "long-stream": 144}
        self.admin.return_value.list_streams.side_effect = self.stream_page
        self.admin.return_value.get_stream.side_effect = lambda key, **kwargs: response(
            SimpleNamespace(retention_in_hours=self.retention[key]))
        self.admin.return_value.list_stream_pools.return_value = response([])
        self.admin.return_value.list_connect_harnesses.return_value = response([])

    def catalog(self, scope, supported, name="partition-count"):
        self.limits.list_limit_definitions.return_value = response([SimpleNamespace(
            name=name, scope_type=scope, is_resource_availability_supported=supported,
            is_eligible_for_limit_increase=True, is_deprecated=False)])
        self.limits.list_limit_values.return_value = response([SimpleNamespace(
            name=name, value=100, scope_type=scope, availability_domain="ad-1" if scope == "AD" else None)])

    def stream_page(self, compartment_id, page=None, **kwargs):
        key, next_page = ("long-stream", None) if page else ("short-stream", "second")
        stream = SimpleNamespace(id=key, partitions=30, lifecycle_state="ACTIVE",
                                 compartment_id=compartment_id)
        return response([stream], next_page)

    def run_cli(self, *args):
        out, err = StringIO(), StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = pilot.main(["--state-dir", str(self.state), *args])
        return code, out.getvalue(), err.getvalue()

    def scan(self, allowed_codes=(0,)):
        config = self.work / "pilot.json"
        config.write_text(json.dumps(self.options))
        code, output, err = self.run_cli("--config", str(config), "scan")
        self.assertIn(code, allowed_codes, err + output)
        html = (self.state / "dashboard.html").read_text()
        embedded = re.search(r'<script type="application/json" id="snapshot">(.*?)</script>', html, re.S)
        self.assertIsNotNone(embedded)
        return json.loads(embedded.group(1))

    def test_shared_inventory_reports_peak_in_days_alerts_once_and_cannot_submit(self):
        snapshot = self.scan()
        self.scan()  # The same observation in a later scan must not republish a warning.
        native, = [row for row in snapshot["rows"] if row["limit"] == "partition-count"]
        self.assertEqual((native["used"], native["maximum"], native["eligible"]), (3, 100, True))
        self.assertEqual(native["source"], "Limits.GetResourceAvailability")
        peak, = [row for row in snapshot["rows"] if row["limit"] == "message-retention"]
        self.assertEqual((peak["used"], peak["maximum"], peak["unit"], peak["scope"], peak["kind"]),
                         (6, 7, "days", "PER_STREAM", "functional_limit"))
        self.assertAlmostEqual(peak["percent"], 100 * 6 / 7)
        self.assertEqual((peak["eligible"], peak["level"]), (False, "Warning"))
        self.retention["long-stream"] = 168
        snapshot = self.scan()
        history = [event["level"] for event in snapshot["events"] if event["id"] == peak["id"]]
        self.assertEqual(history, ["Critical", "Warning"])
        self.assertFalse(snapshot["requests"])
        code, _, err = self.run_cli("draft", peak["id"], "--total", "14", "--reason", "Expected demand")
        self.assertEqual(code, 1, err)
        self.assertIn("eligible", err)
        code, _, _ = self.run_cli("submit", peak["id"])
        self.assertEqual(code, 1)
        self.writer.assert_not_called()

    def test_denied_stream_inventory_cannot_emit_zero_or_recovery(self):
        first = self.scan()
        retention, = [row for row in first["rows"] if row["limit"] == "message-retention"]
        self.admin.return_value.list_streams.side_effect = oci.exceptions.ServiceError(
            403, "NotAuthorized", {}, "Inventory is restricted")
        latest = self.scan(allowed_codes=(2,))
        gap, = [row for row in latest["rows"] if row["limit"] == "message-retention"]
        self.assertIsNone(gap["used"])
        self.assertEqual(gap["level"], "Coverage")
        self.assertTrue(any(r["service"] == "streaming" and r["kind"] == "coverage" and r["status"] == "error"
                            for r in latest["rows"]))
        self.assertEqual([e["level"] for e in latest["events"] if e["id"] == retention["id"]], ["Warning"])
        native, = [row for row in latest["rows"] if row["limit"] == "partition-count"]
        self.assertEqual(native["used"], 3)

    def test_subscription_and_availability_domain_do_not_borrow_regional_counts(self):
        self.options["subscription_id"] = "test-subscription"
        self.catalog("AD", False)
        snapshot = self.scan()
        self.admin.assert_not_called()
        regional = [row for row in snapshot["rows"] if row["limit"] == "partition-count"]
        row, = regional
        self.assertIsNone(row["used"])
        self.assertEqual((row["availability_domain"], row["subscription"]), ("ad-1", "test-subscription"))
        del self.options["subscription_id"]
        snapshot = self.scan()
        ad, = [row for row in snapshot["rows"] if row["limit"] == "partition-count" and
               row["availability_domain"] == "ad-1"]
        self.assertIsNone(ad["used"])
        self.assertEqual(ad["level"], "Coverage")

    def test_regional_inventory_is_visible_when_every_ad_lacks_native_usage(self):
        self.catalog("AD", True)
        values = [SimpleNamespace(name="partition-count", value=cap, scope_type="AD", availability_domain=domain)
                  for domain, cap in (("ad-1", 10), ("ad-2", 20))]
        self.limits.list_limit_values.return_value = response(values)
        native_usage = {}

        def availability(service, limit, compartment, **kwargs):
            return response(SimpleNamespace(used=native_usage.get(kwargs["availability_domain"]),
                                            fractional_usage=None, effective_quota_value=None))

        self.limits.get_resource_availability.side_effect = availability
        snap = self.scan()
        partitions = [r for r in snap["rows"] if r["limit"] == "partition-count"]
        domains = {r["availability_domain"]: r for r in partitions if r["scope_type"] == "AD"}
        self.assertEqual({d: (r["used"], r["maximum"], r["scope"]) for d, r in domains.items()},
                         {"ad-1": (None, 10, "ad-1"), "ad-2": (None, 20, "ad-2")})
        inventory, = [r for r in partitions if r["scope_type"] == "REGION"]
        self.assertEqual((inventory["scope"], inventory["used"], inventory["kind"], inventory["level"]),
                         ("east", 60, "inventory", "Coverage"))
        self.assertTrue(all(inventory[k] is None for k in (
            "availability_domain", "maximum", "service_maximum", "maximum_source", "percent")))
        self.assertFalse(inventory["eligible"])
        self.assertIn("no availability-domain breakdown", inventory["note"])
        self.assertFalse(any(e["id"] == inventory["id"] for e in snap["events"]))
        self.assertFalse(snap["requests"])

        native_usage["ad-2"] = 0
        partitions = [r for r in self.scan()["rows"] if r["limit"] == "partition-count"]
        self.assertEqual({(r["scope_type"], r["scope"], r["used"]) for r in partitions},
                         {("AD", "ad-1", None), ("AD", "ad-2", 0)})

        native_usage.clear()
        self.admin.return_value.list_streams.side_effect = oci.exceptions.ServiceError(
            403, "NotAuthorized", {}, "Inventory is restricted")
        partitions = [r for r in self.scan(allowed_codes=(2,))["rows"] if r["limit"] == "partition-count"]
        self.assertEqual({(r["scope_type"], r["scope"], r["used"]) for r in partitions},
                         {("AD", "ad-1", None), ("AD", "ad-2", None)})

    def test_unallocated_regional_peak_keeps_its_inventory_unit(self):
        self.catalog("AD", False, name="message-retention")
        rows = [r for r in self.scan()["rows"] if r["limit"] == "message-retention"]
        ad, = [r for r in rows if r["scope_type"] == "AD"]
        peak, = [r for r in rows if r["scope_type"] == "REGION"]
        self.assertEqual((ad["maximum"], ad["used"], peak["used"], peak["unit"], peak["maximum"], peak["level"]),
                         (100, None, 144, "hours", None, "Coverage"))
        self.assertIn("Highest observed usage", peak["note"])

    def test_missing_native_usage_can_be_estimated_but_a_native_zero_wins(self):
        self.catalog("REGION", False)
        snapshot = self.scan()
        estimate, = [row for row in snapshot["rows"] if row["limit"] == "partition-count"]
        self.assertEqual((estimate["used"], estimate["maximum"], estimate["eligible"]), (60, 100, False))
        self.assertEqual((estimate["kind"], estimate["status"], estimate["lower_bound"]),
                         ("inventory", "partial", True))
        self.assertEqual(estimate["level"], "Coverage")
        self.catalog("REGION", True)
        self.limits.get_resource_availability.return_value = response(
            SimpleNamespace(used=0, fractional_usage=None, effective_quota_value=None))
        snapshot = self.scan()
        native, = [row for row in snapshot["rows"] if row["limit"] == "partition-count"]
        self.assertEqual((native["used"], native["source"], native["level"]),
                         (0, "Limits.GetResourceAvailability", "Healthy"))

    def test_private_cap_override_compares_in_its_own_units(self):
        (self.work / "caps.conf").write_text("STREAMING_MESSAGE_RETENTION_LIMIT = 160 hours\n")
        self.options["inventory_settings_file"] = "caps.conf"
        snapshot = self.scan()
        peak, = [row for row in snapshot["rows"] if row["limit"] == "message-retention"]
        self.assertEqual((peak["used"], peak["maximum"], peak["unit"], peak["percent"]),
                         (144, 160, "hours", 90))
        self.assertEqual((peak["maximum_display"], peak["maximum_source"], peak["level"]),
                         ("160 hours", "Configured functional limit", "Warning"))

    def test_global_native_limit_does_not_return_as_a_configured_cap_in_a_second_region(self):
        self.options.update(services=["identity"], regions=["east", "west"])
        self.limits.list_services.return_value = response([SimpleNamespace(name="identity")])
        self.catalog("GLOBAL", True, name="dynamic-groups-count")
        snapshot = self.scan()
        group_limit, = [row for row in snapshot["rows"] if row["limit"] == "dynamic-groups-count"]
        self.assertEqual((group_limit["region"], group_limit["kind"], group_limit["used"],
                          group_limit["maximum"]), ("GLOBAL", "service_limit", 3, 100))

    def test_late_global_native_read_supersedes_an_earlier_manual_fallback(self):
        del self.options["compartments"]
        self.options.update(services=["identity"], regions=["east", "west"])
        self.limits.list_services.return_value = response([SimpleNamespace(name="identity")])
        self.catalog("GLOBAL", True, name="dynamic-groups-count")
        self.limits.get_resource_availability.side_effect = [
            response(SimpleNamespace(used=None, fractional_usage=None, effective_quota_value=None)),
            response(SimpleNamespace(used=3, fractional_usage=None, effective_quota_value=None)),
        ]
        for method in ("list_users", "list_groups", "list_policies", "list_network_sources", "list_domains"):
            getattr(self.identity, method).return_value = response([])
        self.identity.list_dynamic_groups.return_value = response([SimpleNamespace(id="visible-group")])
        snapshot = self.scan()
        self.identity.list_dynamic_groups.assert_called()
        group_limit, = [row for row in snapshot["rows"] if row["limit"] == "dynamic-groups-count"]
        self.assertEqual((group_limit["region"], group_limit["api_region"], group_limit["kind"],
                          group_limit["used"], group_limit["eligible"]), ("GLOBAL", "west", "service_limit", 3, True))

    def test_incomplete_warning_after_complete_critical_cannot_lower_alert_state(self):
        del self.options["compartments"]
        self.options["complete_inventory"] = True
        self.retention["long-stream"] = 168
        first = self.scan()
        peak, = [row for row in first["rows"] if row["limit"] == "message-retention"]
        self.assertEqual((peak["status"], peak["level"]), ("measured", "Critical"))
        self.options["complete_inventory"] = False
        self.retention["long-stream"] = 144
        middle = self.scan()
        partial, = [row for row in middle["rows"] if row["id"] == peak["id"]]
        self.assertEqual((partial["status"], partial["lower_bound"]), ("partial", True))
        self.assertAlmostEqual(partial["percent"], 100 * 6 / 7)
        self.options["complete_inventory"] = True
        self.retention["long-stream"] = 168
        last = self.scan()
        self.assertEqual([e["level"] for e in last["events"] if e["id"] == peak["id"]], ["Critical"])

    def test_matching_native_and_manual_region_counts_share_alert_history(self):
        self.options["rules"] = [{"service": "streaming", "limit": "partition-count", "critical_percent": 50,
                                  "warn_percent": 40}]
        self.limits.get_resource_availability.return_value = response(
            SimpleNamespace(used=60, fractional_usage=None, effective_quota_value=None))
        for native in (False, True, False):
            self.catalog("REGION", native)
            snapshot = self.scan()
            partitions, = [row for row in snapshot["rows"] if row["limit"] == "partition-count"]
            self.assertEqual((partitions["used"], partitions["level"], partitions["eligible"]),
                             (60, "Critical", native))
        alerts = [e for e in snapshot["events"] if "partition-count" in e["body"]]
        self.assertEqual([e["level"] for e in alerts], ["Critical"])

    def test_queue_metrics_convert_minute_bytes_to_mb_per_second_without_false_recovery(self):
        self.options.update(services=["queue"], complete_inventory=True)
        del self.options["compartments"]
        self.limits.list_services.return_value = response([SimpleNamespace(name="queue")])
        self.catalog("REGION", True, name="queues-max-count")
        admin = self.stack.enter_context(patch.object(oci.queue, "QueueAdminClient")).return_value
        messages = self.stack.enter_context(patch.object(oci.queue, "QueueClient")).return_value
        monitoring = self.stack.enter_context(patch.object(oci.monitoring, "MonitoringClient")).return_value
        queue = oci.queue.models.QueueSummary(id="queue-id", compartment_id="tenant", lifecycle_state="ACTIVE",
                                             messages_endpoint="https://queue.example.invalid")
        admin.list_queues.return_value = response(oci.queue.models.QueueCollection(items=[queue]))
        admin.get_queue.return_value = response(oci.queue.models.Queue(messages_endpoint=queue.messages_endpoint))
        admin.list_consumer_groups.return_value = response(oci.queue.models.ConsumerGroupCollection(items=[]))
        messages.list_channels.return_value = response(oci.queue.models.ChannelCollection(items=[]))
        messages.get_stats.return_value = response(oci.queue.models.QueueStats(queue=oci.queue.models.Stats()))
        point = SimpleNamespace(value=540_000_000)
        series = SimpleNamespace(dimensions={"resourceId": queue.id}, aggregated_datapoints=[point])
        monitoring.summarize_metrics_data.return_value = response([series])
        snapshot = self.scan()
        rate, = [row for row in snapshot["rows"] if row["limit"] == "ingress-data-rate"]
        self.assertEqual((rate["used"], rate["maximum"], rate["unit"], rate["percent"]), (9, 10, "MB/s", 90))
        self.assertEqual((rate["status"], rate["lower_bound"], rate["level"]), ("partial", True, "Critical"))
        point.value = 60_000_000
        snapshot = self.scan()
        rate, = [row for row in snapshot["rows"] if row["limit"] == "ingress-data-rate"]
        self.assertEqual((rate["used"], rate["level"]), (1, "Coverage"))
        self.assertEqual([e["level"] for e in snapshot["events"] if e["id"] == rate["id"]], ["Critical"])

    def test_inventory_cli_uses_same_stream_measurement_and_native_priority(self):
        from limits_inventory import collector
        report = self.work / "streaming.csv"
        args = ["get-limits-service-usage.py", "--service", "streaming", "--region", "east",
                "--csv", str(report), "--only-with-usage"]
        with patch.object(sys, "argv", args), redirect_stdout(StringIO()), redirect_stderr(StringIO()) as err:
            self.assertEqual(collector.main(), 0, err.getvalue())
        with report.open(newline="") as source:
            rows = {row["LIMIT"]: row for row in csv.DictReader(source)}
        self.assertEqual(rows["partition-count"]["USED"], "3")
        retention = rows["message-retention"]
        self.assertEqual((retention["USED"], retention["MAX"], retention["USED%"], retention["FUNCTIONAL"]),
                         ("6.00 days", "7 days", "85.7%", "Yes"))


if __name__ == "__main__":
    unittest.main()
