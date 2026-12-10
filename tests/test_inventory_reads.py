import unittest
from types import SimpleNamespace
from unittest.mock import patch

from limits_inventory import MANUAL_SERVICES, collect_manual, collector


class InventoryReadsTest(unittest.TestCase):
    def test_denied_list_does_not_turn_into_a_dashboard_zero(self):
        class Schedule:
            def list_schedules(self, compartment_id):
                if compartment_id == "restricted":
                    raise PermissionError("private request details")
                return []

        with patch.object(collector, "create_client", return_value=Schedule()), patch.object(
                collector, "paged", side_effect=lambda method, *a, **kw: method(*a, **kw)):
            params = ({}, None, "tenancy", ["visible", "restricted"], "resource-scheduler")
            # The original CLI still exposes its historical best-effort result.
            self.assertEqual(collector.manual_usage_by_service(*params), {"schedule-count": 0})
            counts, errors = collect_manual(*params)
            self.assertEqual(counts, {"schedule-count": None})
            self.assertEqual(errors, ("list_schedules (PermissionError)",))
            self.assertEqual(collect_manual({}, None, "tenancy", ["visible"], "resource-scheduler"),
                             ({"schedule-count": 0}, ()))

    def test_unavailable_resource_detail_qualifies_nonzero_peak(self):
        class Balancers:
            def list_load_balancers(self, compartment_id):
                return [SimpleNamespace(id=id) for id in ("readable", "restricted")]

            def get_load_balancer(self, id):
                if id == "restricted":
                    raise PermissionError("private resource name")
                return SimpleNamespace(data=SimpleNamespace(listeners={"one": {}, "two": {}}))

        with patch.object(collector, "create_client", return_value=Balancers()), patch.object(
                collector, "paged", side_effect=lambda method, *a, **kw: method(*a, **kw)):
            counts, errors = collect_manual({}, None, "tenancy", ["visible"], "load-balancer")
        self.assertEqual(counts["listeners-per-lb-count"], 2)
        self.assertIsNone(counts["hostnames-per-lb-count"])
        self.assertEqual(errors, ("get_load_balancer (PermissionError)",))

    def test_queue_paging_denied_and_malformed_data_are_observable(self):
        class Denied:
            def list_queues(self, compartment_id):
                raise collector.oci.exceptions.ServiceError(403, "NotAuthorized", {}, "private request URL")

        class MissingItems:
            def list_queues(self, compartment_id):
                return SimpleNamespace(data=SimpleNamespace(), headers={})

        with patch.object(collector, "create_client", return_value=Denied()):
            self.assertEqual(collect_manual({}, None, "tenancy", ["visible"], "queue"),
                             ({}, ("list_queues (403 NotAuthorized)",)))
        with patch.object(collector, "create_client", return_value=MissingItems()):
            counts, errors = collect_manual({}, None, "tenancy", ["visible"], "queue")
        self.assertIsNone(counts["queues-max-count"])
        self.assertEqual(errors, ("list_queues (ValueError)",))

    def test_all_dispatch_families_are_exposed(self):
        self.assertEqual(MANUAL_SERVICES, {
            "batch-computing", "block-storage", "certificates", "container-engine", "dns", "faas",
            "fast-connect", "identity", "load-balancer", "notifications", "queue", "regions",
            "resource-scheduler", "secrets", "streaming", "vcn",
        })


if __name__ == "__main__":
    unittest.main()
