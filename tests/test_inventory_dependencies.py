"""Exercise selection against all outputs actually produced by Michael's collectors."""
from collections import Counter
from types import SimpleNamespace as Model
import unittest
from unittest.mock import patch

from limits_inventory import collector
from inventory_parallel import InventoryExecutor


class InventoryAPI:
    """One populated page per operation, with related jobs, tasks, queues and resources."""

    def __init__(self):
        self.calls = Counter()
        self.denied = set()

    def __getattr__(self, name):
        if not name.startswith(("list_", "get_")) and name != "summarize_metrics_data":
            raise AttributeError(name)

        def read(*args, **kwargs):
            self.calls[name] += 1
            if name in self.denied:
                raise collector.oci.exceptions.ServiceError(403, "NotAuthorized", {}, "Private request details")
            data = self.data(name)
            return collector.oci.response.Response(200, {}, data, None)

        read.__name__ = name
        return read

    @staticmethod
    def data(name):
        if name == "list_channels":
            return ["channel-a", "channel-b"]
        if name == "get_function":
            return Model(provisioned_concurrency_config=Model(count=2), memory_in_mbs=128)
        if name == "get_load_balancer":
            return Model(backend_sets={"b": {}}, listeners={"l": {}}, hostnames={"h": {}},
                         rule_sets={"r": Model(items=["rule"])}, routing_policies={})
        if name == "get_queue":
            return Model(messages_endpoint="https://queue.example.invalid", retention_in_seconds=86400,
                         visibility_in_seconds=60, timeout_in_seconds=5)
        if name == "get_stats":
            return Model(queue=Model(in_flight_messages=3, visible_messages=4, size_in_bytes=32))
        if name == "get_stream":
            return Model(retention_in_hours=144)
        if name == "summarize_metrics_data":
            return [Model(dimensions={"resourceId": "resource"}, aggregated_datapoints=[Model(value=600)])]
        # A valid relationship for each join. Different fields are consumed by different reducers.
        return [Model(id="resource", compartment_id="root", vcn_id="vcn", job_id="resource",
                      batch_context_id="ctx", batch_job_pool_id="pool", lifecycle_state=(
                          "IN_PROGRESS" if name == "list_batch_tasks" else "ACTIVE"),
                      volume_ids=["v1", "v2"], license_type="FREE", region_name="region", statements=["a", "b"],
                      scope="GLOBAL", certificates_resource_id="cert", time_of_deletion=True,
                      port_speed_shape_name="10 Gbps", node_config_details=Model(size=2), size=1,
                      partitions=3, configuration=Model(source=Model(service="flowlogs")))]


class InventoryDependenciesTest(unittest.TestCase):
    def setUp(self):
        self.api = InventoryAPI()
        clients = patch.object(collector, "create_client", return_value=self.api)
        clients.start()
        self.addCleanup(clients.stop)

    def read(self, service, metrics):
        self.api.calls.clear()
        return collector.collect_manual({}, self.api, "root", ["root"], service, needed=metrics)

    def test_each_output_matches_the_full_inventory_and_only_reads_its_dependencies(self):
        for service in sorted(collector.MANUAL_SERVICES):
            baseline = collector.manual_usage_by_service({}, self.api, "root", ["root"], service)
            self.assertEqual(set(baseline), collector.manual_metric_names(service), service)
            for name, expected in baseline.items():
                with self.subTest(service=service, metric=name):
                    selected, errors = self.read(service, {name})
                    self.assertEqual(errors, ())
                    self.assertEqual(selected, {name: expected})
                    self.assertEqual(set(self.api.calls), set(collector.MANUAL_DEPENDENCIES[service][name]))

    def test_batch_computing_shares_each_list_across_all_missing_metrics(self):
        metrics = {"batch-fleet-per-context-count", "batch-tasks-per-job-count",
                   "batch-concurrent-tasks-per-context-count", "batch-concurrent-tasks-per-fleet-count"}
        result, errors = self.read("batch-computing", metrics)
        self.assertEqual(result, dict.fromkeys(metrics, 1))
        self.assertEqual(errors, ())
        self.assertEqual(self.api.calls, {"list_batch_job_pools": 1, "list_batch_jobs": 1, "list_batch_tasks": 1})

    def test_covered_dependency_denial_cannot_hide_an_independent_usable_reading(self):
        self.api.denied = {"list_batch_jobs", "list_batch_contexts"}
        value, errors = self.read("batch-computing", {"batch-tasks-per-job-count"})
        self.assertEqual((value, errors), ({"batch-tasks-per-job-count": 1}, ()))
        self.assertEqual(self.api.calls, {"list_batch_tasks": 1})
        value, errors = self.read("batch-computing", {"batch-concurrent-tasks-per-context-count"})
        self.assertEqual(value, {"batch-concurrent-tasks-per-context-count": None})
        self.assertEqual(errors, ("list_batch_jobs (403 NotAuthorized)",))

    def test_queue_selects_the_requested_metric_direction_and_shares_detail_reads(self):
        value, errors = self.read("queue", {"egress-data-rate", "message-retention", "polling-timeout",
                                            "storage-per-queue", "messages-per-queue"})
        self.assertEqual(errors, ())
        self.assertEqual(value, {"egress-data-rate": 10, "message-retention": 86400, "polling-timeout": 5,
                                 "storage-per-queue": 32, "messages-per-queue": 7})
        self.assertEqual(self.api.calls, {"list_queues": 1, "get_queue": 1,
                                         "get_stats": 1, "summarize_metrics_data": 1})

    def test_empty_demand_does_not_touch_oci(self):
        for service in collector.MANUAL_SERVICES:
            with self.subTest(service=service):
                self.assertEqual(self.read(service, set()), ({}, ()))
                self.assertFalse(self.api.calls)

    def test_malformed_streaming_page_preserves_successful_partition_count(self):
        def malformed(name):
            if name == "list_connect_harnesses":
                return Model(items=None)
            return InventoryAPI.data(name)

        with patch.object(self.api, "data", side_effect=malformed), InventoryExecutor(1) as executor:
            result, errors = collector.collect_manual({}, self.api, "root", ["root"], "streaming",
                needed={"partition-count", "connect-harness-count"}, executor=executor)
        self.assertEqual(result, {"partition-count": 3})
        self.assertEqual(errors, ("list_connect_harnesses (ValueError)",))
