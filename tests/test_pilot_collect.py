import unittest
from contextlib import ExitStack
from types import SimpleNamespace as Model
from unittest.mock import Mock, patch

import pilot_collect as pilot


def definition(name, scope="REGION", supported=True, eligible=True):
    return Model(name=name, scope_type=scope, is_resource_availability_supported=supported,
                 is_eligible_for_limit_increase=eligible, is_deprecated=False)


def value(name, maximum, scope="REGION", ad=None):
    return Model(name=name, value=maximum, scope_type=scope, availability_domain=ad)


def availability(used, quota=None, fractional=None):
    return Model(data=Model(used=used, fractional_usage=fractional, effective_quota_value=quota))


class AccessDenied(Exception):
    status = 404
    code = "NotAuthorizedOrNotFound"


class CollectorTest(unittest.TestCase):
    def setUp(self):
        self.config = {"tenancy": "tenant", "region": "east"}
        self.signer = object()
        self.clients = {region: Mock() for region in ("east", "west")}
        self.identity = Mock()
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.make_limits = self.stack.enter_context(patch.object(
            pilot.oci.limits, "LimitsClient", side_effect=lambda c, **kwargs: self.clients[c["region"]]))
        self.make_identity = self.stack.enter_context(patch.object(
            pilot.oci.identity, "IdentityClient", return_value=self.identity))
        self.stack.enter_context(patch.object(pilot, "_all_pages", side_effect=lambda op, *a, **kw: op(*a, **kw)))

    def catalog(self, region, family, definitions, values):
        client = self.clients[region]
        client.list_services.return_value = [Model(name=family)]
        client.list_limit_definitions.return_value = definitions
        client.list_limit_values.return_value = values
        return client

    def scan(self, regions=("east",), **options):
        return pilot.collect_limits(self.config, self.signer, regions, options)

    def test_large_service_reports_position_and_updates_heartbeat_without_flooding_output(self):
        names = ["first-limit", "private/path"] + [f"core-count-{i}" for i in range(19)]
        self.catalog("east", "compute", [definition(name, supported=False) for name in names],
                     [value(name, 100) for name in names])
        progress = Mock()
        with patch.object(pilot.time, "monotonic", side_effect=[0, *range(21)]):
            pilot.collect_limits(self.config, self.signer, ["east"], {"services": ["compute"]}, progress)
        printed = [call.args[0] for call in progress.call_args_list]
        details = [call.args[0] for call in progress.detail.call_args_list]
        self.assertEqual([line.split(" — ")[-1] for line in printed if " — limit " in line],
                         ["limit 1/21 (first-limit)", "limit 16/21 (core-count-13)"])
        self.assertTrue(details[-1].endswith("limit 21/21 (core-count-18)"))
        self.assertTrue(any("limit 2/21 (" in line for line in details))
        self.assertFalse(any("private/path" in line for line in printed + details))

    def test_subscription_ad_quota_and_fractional_usage(self):
        c = self.catalog("east", "compute", [definition("cores", "AD")], [value("cores", 20, "AD", "a1")])
        c.get_resource_availability.side_effect = [
            availability(8, 10, 7.5), availability(3, 4, 2.5), availability(1)
        ]
        rows = [r for r in self.scan(compartments=["tenant", "project", "other"], services=["compute"],
                                     subscription_id="sub") if r["kind"] != "coverage"]
        self.assertEqual([(r["compartment"], r["kind"], r["used"], r["maximum"], r["eligible"]) for r in rows], [
            ("tenant", "service_limit", 7.5, 20, True), ("tenant", "compartment_quota", 7.5, 10, False),
            ("project", "compartment_quota", 2.5, 4, False), ("other", "inventory", 1, None, False)])
        for row in rows:
            self.assertEqual((row["region"], row["api_region"], row["scope_type"], row["scope"],
                              row["availability_domain"], row["subscription"]), ("east", "east", "AD", "a1", "a1", "sub"))
        self.make_limits.assert_called_once_with(self.config, signer=self.signer)
        c.list_services.assert_called_once_with("tenant", subscription_id="sub")
        c.list_limit_definitions.assert_called_once_with(compartment_id="tenant", service_name="compute", subscription_id="sub")
        c.list_limit_values.assert_called_once_with(compartment_id="tenant", service_name="compute", subscription_id="sub")
        c.get_resource_availability.assert_any_call("compute", "cores", "project", availability_domain="a1", subscription_id="sub")

    def test_global_retries_unknown_then_deduplicates_and_scans_second_region(self):
        item = definition("shared", "GLOBAL")
        east = self.catalog("east", "other", [item], [value("shared", 10, "GLOBAL")])
        east.get_resource_availability.side_effect = AccessDenied()
        west = self.catalog("west", "other", [item, definition("regional")],
                            [value("shared", 10, "GLOBAL"), value("regional", 25)])
        west.get_resource_availability.return_value = availability(4)
        rows = self.scan(("east", "west"), services=["other"], compartments=["tenant"])
        self.assertEqual({(r["limit"], r["region"], r["api_region"], r["scope"], r["used"]) for r in rows},
                         {("shared", "GLOBAL", "west", "tenant", 4), ("regional", "west", "west", "west", 4)})

    def test_same_global_limit_keeps_the_strongest_usable_inventory_bound(self):
        import pilot as app
        import pilot_inventory

        name = "dynamic-groups-count"
        self.identity.list_compartments.return_value = []
        for region in ("east", "west"):
            client = self.catalog(region, "identity", [definition(name, "GLOBAL")], [value(name, 10, "GLOBAL")])
            client.get_resource_availability.return_value = availability(None)

        cases = [({}, ("list_dynamic_groups 403",)), ({name: None}, ("list_dynamic_groups 403",)),
                 ({name: 2}, ()), ({name: 8}, ())]
        for first in cases:
            with self.subTest(first=first), patch.object(pilot_inventory, "collect_manual",
                                                         side_effect=[first, ({name: 7}, ())]):
                rows = self.scan(("east", "west"), services=["identity"], inventory_settings={})
                self.assertEqual(len(rows), len({app.row_id(row) for row in rows}))
                best, = [row for row in rows if row["limit"] == name]
                self.assertTrue(best["tracks_service_limit"])
                self.assertTrue(best["lower_bound"])
                self.assertEqual(best["used"], max(first[0].get(name) or 0, 7))

    def test_denials_definition_only_and_missing_watch_values(self):
        c = self.catalog("east", "database",
                         [definition("missing-value", "AD"), definition("supported"), definition("unsupported", supported=False)],
                         [value("supported", 30), value("unsupported", 10)])
        c.get_resource_availability.side_effect = AccessDenied()
        rows = {r["limit"]: r for r in self.scan(services=["database"])}
        self.assertEqual([(rows[name]["used"], rows[name]["status"]) for name in ("missing-value", "supported", "unsupported")],
                         [(None, "unavailable")] * 3)
        self.assertIn("NotAuthorizedOrNotFound", rows["supported"]["note"])
        self.assertEqual(rows["missing-value"]["maximum"], None)
        self.assertEqual(rows["exadata-storage-server-x11m-hc-count"]["kind"], "coverage")
        c.get_resource_availability.assert_called_once_with("database", "supported", "tenant")

    def test_values_still_visible_with_catalog_and_definition_access_denied(self):
        c = self.catalog("east", "other", [], [value("objects", 100)])
        c.list_services.side_effect = c.list_limit_definitions.side_effect = AccessDenied()
        c.get_resource_availability.return_value = availability(0)
        rows = self.scan(services=["other"])
        row = next(r for r in rows if r["limit"] == "objects")
        self.assertEqual((row["status"], row["used"], row["maximum"], row["eligible"]), ("measured", 0, 100, False))
        self.assertEqual({r["limit"] for r in rows if r["kind"] == "coverage"}, {"list-services", "list-limit-definitions"})

    def test_policy_inventory_requires_all_compartments(self):
        self.catalog("east", "identity", [definition("policies-count", "GLOBAL", False)],
                     [value("policies-count", 100, "GLOBAL")])
        self.identity.list_compartments.return_value = [Model(id="child")]
        self.identity.list_policies.side_effect = [[Model(id="policy")], AccessDenied()]
        row, = self.scan(services=["identity"])
        self.assertEqual((row["used"], row["status"]), (None, "partial"))
        self.identity.list_compartments.assert_called_once_with("tenant", compartment_id_in_subtree=True,
                                                               access_level="ANY", lifecycle_state="ACTIVE")
        self.make_identity.assert_called_once_with(self.config, signer=self.signer)

    def test_region_inventory_and_subscription_isolation(self):
        self.catalog("east", "regions", [definition("subscribed-region-count", "GLOBAL", False)],
                     [value("subscribed-region-count", 5, "GLOBAL")])
        self.identity.list_region_subscriptions.return_value = [Model(region_name="east", status="READY")]
        row, = self.scan("all", services=["regions"])
        self.assertEqual((row["status"], row["used"], row["source"]), ("measured", 1, "IAM.ListRegionSubscriptions"))
        row, = self.scan(services=["regions"], subscription_id="sub")
        self.assertEqual((row["status"], row["used"]), ("unavailable", None))

    def test_filtered_policy_inventory_requires_asserted_full_visibility(self):
        self.catalog("east", "identity", [definition("policies-count", "GLOBAL", False)],
                     [value("policies-count", 100, "GLOBAL")])
        self.identity.list_compartments.return_value = []
        self.identity.list_policies.return_value = [Model(id="policy")]
        row, = self.scan(services=["identity"])
        self.assertEqual((row["status"], row["used"], row["eligible"]), ("partial", 1, False))
        self.identity.list_policies.return_value = []
        row, = self.scan(services=["identity"])
        self.assertEqual((row["status"], row["used"]), ("partial", None))
        row, = self.scan(services=["identity"], complete_policy_inventory=True)
        self.assertEqual((row["status"], row["used"], row["eligible"]), ("measured", 0, False))

    def test_ocir_only_and_empty_catalog(self):
        self.assertEqual(self.scan(services=["ocir"]), [])
        self.make_limits.assert_not_called()
        self.clients["east"].list_services.return_value = []
        row, = self.scan()
        self.assertEqual((row["kind"], row["limit"], row["status"]), ("coverage", "catalog", "unavailable"))

    def test_shapes_and_generations_have_independent_gaps(self):
        c = self.catalog("east", "compute", [], [value("standard-e3-core-ad-count", 12)])
        c.get_resource_availability.return_value = availability(3)
        gaps = {r["limit"] for r in self.scan(services=["compute"]) if r["kind"] == "coverage"}
        self.assertEqual(gaps, {"standard-e3-memory*-count", "standard-e5-core*-count", "standard-e5-memory*-count"})
        c = self.catalog("east", "database", [], [value("exadata-storage-server-x9m-count", 12)])
        gaps = {r["limit"] for r in self.scan(services=["database"]) if r["kind"] == "coverage"}
        self.assertIn("exadata-storage-server-x11m-hc-count", gaps)
        self.assertNotIn("exadata-storage-server-x9m*-count", gaps)

    def test_compartment_only_reader_discovered_after_root_denial(self):
        c = self.catalog("east", "other", [definition("items"), definition("size"), definition("static", supported=False)],
                         [value("items", 30), value("size", 40), value("static", 50)])
        self.identity.list_compartments.return_value = [Model(id="child")]
        c.get_resource_availability.side_effect = [AccessDenied(), availability(2, 4), AccessDenied(), availability(6)]
        rows = self.scan(services=["other"])
        self.assertEqual([(r["limit"], r["kind"], r["status"], r["used"], r["maximum"]) for r in rows], [
            ("items", "service_limit", "unavailable", None, 30), ("items", "compartment_quota", "measured", 2, 4),
            ("size", "service_limit", "unavailable", None, 40), ("size", "inventory", "partial", 6, None),
            ("static", "service_limit", "unavailable", None, 50)])
        self.identity.list_compartments.assert_called_once_with("tenant", compartment_id_in_subtree=True,
                                                               access_level="ACCESSIBLE", lifecycle_state="ACTIVE")
        self.assertEqual(c.get_resource_availability.call_count, 4)

    def test_failed_child_discovery_preserves_root_and_explicit_child_access(self):
        c = self.catalog("east", "other", [definition("items")], [value("items", 30)])
        c.get_resource_availability.side_effect = [AccessDenied(), availability(5, 10)]
        self.identity.list_compartments.side_effect = AccessDenied()
        rows = {r["limit"]: r for r in self.scan(services=["other"])}
        self.assertEqual(rows["items"]["status"], "unavailable")
        self.assertEqual(rows["accessible-compartments"]["status"], "error")
        row, = self.scan(services=["other"], compartments=["child"])
        self.assertEqual((row["compartment"], row["kind"], row["maximum"]), ("child", "compartment_quota", 10))
        self.assertEqual(self.identity.list_compartments.call_count, 1)


if __name__ == "__main__":
    unittest.main()
