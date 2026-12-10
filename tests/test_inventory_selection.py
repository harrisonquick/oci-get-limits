from collections import Counter
from threading import Barrier
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import pilot_inventory as inventory
from inventory_parallel import InventoryExecutor


def base(service):
    return dict(service=service, tenancy="root", compartment="root", subscription=None,
                region="east", api_region="east", scope="east", scope_type="REGION", availability_domain=None,
                kind="service_limit", eligible=False, used=None, maximum=None)


def native(service, name, used=None, **scope):
    return dict(base(service), **dict(limit=name, source="Limits.GetResourceAvailability",
                status="measured" if used is not None else "unavailable", used=used,
                maximum=20, service_maximum=20, **scope))


class SelectionTest(unittest.TestCase):
    def test_complete_region_uses_native_zero_without_compartment_discovery(self):
        name = "schedule-count"
        rows = [native("resource-scheduler", name, 0)]
        discover = Mock(side_effect=AssertionError("unneeded compartment discovery"))
        with patch.object(inventory, "collect_manual") as read:
            result = inventory.supplement(rows, base("resource-scheduler"), {}, None, ["root"],
                                          {"inventory_settings": {}}, discover, {name})
        self.assertEqual(result, rows)
        read.assert_not_called()
        discover.assert_not_called()

    def test_each_selected_compartment_has_its_own_demand(self):
        name = "schedule-count"
        rows = [native("resource-scheduler", name, 0, compartment="first"),
                native("resource-scheduler", name, compartment="second")]
        with patch.object(inventory, "collect_manual", return_value=({name: 7}, ())) as read:
            result = inventory.supplement(rows, base("resource-scheduler"), {}, None, ["first", "second"],
                                          {"inventory_settings": {}, "compartments": ["first", "second"]},
                                          Mock(side_effect=AssertionError), {name})
        self.assertEqual(read.call_count, 1)
        self.assertEqual(read.call_args.args[3], ["second"])
        self.assertEqual(read.call_args.kwargs["needed"], {name})
        self.assertEqual([(r["compartment"], r["used"]) for r in result], [("first", 0), ("second", 7)])

    def test_regional_ad_rollup_only_when_all_ad_readings_missing(self):
        name = "volumes-per-group"
        rows = [native("block-storage", name, availability_domain=ad, scope_type="AD", scope=ad)
                for ad in ("AD-1", "AD-2")]
        self.assertEqual(inventory.inventory_demand("block-storage", rows, {name}, set()), ({name}, {name}))
        rows[1]["used"] = 0
        self.assertEqual(inventory.inventory_demand("block-storage", rows, {name}, set()), (set(), set()))

    def test_prior_global_usage_only_suppresses_equivalent_results(self):
        name = "schedule-count"
        self.assertEqual(inventory.inventory_demand("resource-scheduler", [], set(), set(), {name}),
                         (set(), set()))
        regional = [native("resource-scheduler", name)]
        self.assertEqual(inventory.inventory_demand("resource-scheduler", regional, {name}, set(), {name}),
                         ({name}, set()))

    def test_unadvertised_and_configured_measurements_survive_partial_catalog(self):
        # The configured retention ceiling still needs usage. List the other
        # available counters as raw inventory even if the service catalog omits them.
        names = inventory.collector.manual_metric_names("streaming")
        rows = [native("streaming", "partition-count", 0)]
        needed, _ = inventory.inventory_demand("streaming", rows, {"partition-count"}, {"message-retention"})
        self.assertEqual(needed, names - {"partition-count"})
        self.assertIn("connect-harness-count", needed)
        self.assertIn("message-retention", needed)

    def test_planned_batch_retains_every_eager_row_with_half_the_list_calls(self):
        service = "batch-computing"
        names = inventory.collector.manual_metric_names(service)
        missing = {"batch-fleet-per-context-count", "batch-tasks-per-job-count",
                   "batch-concurrent-tasks-per-context-count", "batch-concurrent-tasks-per-fleet-count"}
        rows = [native(service, name, None if name in missing else 0) for name in sorted(names)]
        jobs = [SimpleNamespace(id="job", batch_context_id="context", batch_job_pool_id="pool")]
        tasks = [SimpleNamespace(id=f"t{i}", job_id="job", lifecycle_state="IN_PROGRESS") for i in range(3)]
        pools = [SimpleNamespace(id="pool", batch_context_id="context")]
        data = {"list_batch_job_pools": pools, "list_batch_tasks": tasks, "list_batch_jobs": jobs}
        calls = Counter()
        client = Mock()

        def paged(method, compartment_id):
            operation = method._mock_name
            calls[operation] += 1
            return data.get(operation, []) if compartment_id == "child" else []

        def collect():
            return inventory.supplement(rows, base(service), {}, None, ["root"],
                                        {"inventory_settings": {}}, lambda: (["root", "child"], True), names)

        with patch.object(inventory.collector, "create_client", return_value=client), \
                patch.object(inventory.collector, "paged", side_effect=paged):
            optimized = collect()
            self.assertEqual(calls, Counter({operation: 2 for operation in data}))
            calls.clear()
            with patch.object(inventory, "inventory_demand", return_value=(names, set())):
                eager = collect()
            self.assertEqual(sum(calls.values()), 12)
        self.assertEqual(optimized, eager)
        observations = {row["limit"]: row for row in optimized}
        self.assertEqual(observations["batch-tasks-per-job-count"]["used"], 3)
        self.assertEqual(observations["batch-job-count"]["source"], "Limits.GetResourceAvailability")

    def test_explicit_batch_compartments_overlap_and_keep_their_own_results(self):
        service, metric = "batch-computing", "batch-job-count"
        names = inventory.collector.manual_metric_names(service)
        compartments = ["small", "large", "covered"]
        rows = [native(service, name, None if name == metric and compartment != "covered" else 0,
                       compartment=compartment, kind="inventory")
                for compartment in compartments for name in sorted(names)]
        started = Barrier(2, timeout=4)
        reads = []

        class BatchClient:
            def __init__(self, config):
                pass

            def list_batch_jobs(self, compartment_id, **kwargs):
                reads.append(compartment_id)
                started.wait()
                jobs = [SimpleNamespace(id=f"{compartment_id}-{n}") for n in range(1 if compartment_id == "small" else 3)]
                return SimpleNamespace(data=jobs, headers={})

        with patch.object(inventory.collector.oci.batch, "BatchComputingClient", BatchClient), InventoryExecutor(2) as executor:
            result = inventory.supplement(rows, base(service), {}, None, compartments,
                                          {"inventory_settings": {}, "compartments": compartments},
                                          Mock(side_effect=AssertionError), names, executor=executor)
        self.assertCountEqual(reads, ["small", "large"])
        self.assertEqual([(r["compartment"], r["used"]) for r in result if r["limit"] == metric],
                         [("small", 1), ("large", 3), ("covered", 0)])


if __name__ == "__main__":
    unittest.main()
