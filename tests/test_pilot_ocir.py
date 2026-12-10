import unittest
from concurrent.futures import CancelledError
from types import SimpleNamespace
from unittest.mock import Mock, patch

from pilot_ocir import collect_ocir


def repo(name, images=3):
    return SimpleNamespace(id=name, compartment_id="team", display_name=name,
                           image_count=images, layers_size_in_bytes=9_000_000_000)


def page(*repositories, count=None, size=2_400_000_000, token=None):
    collection = SimpleNamespace(items=list(repositories), layers_size_in_bytes=size,
                                 repository_count=len(repositories) if count is None else count)
    return SimpleNamespace(data=collection, next_page=token)


class OcirInventoryTest(unittest.TestCase):
    def setUp(self):
        self.client = Mock()
        factory = patch("pilot_ocir._artifacts_client", return_value=self.client)
        self.addCleanup(factory.stop)
        self.factory = factory.start()
        self.settings = dict(repository_limit=20, images_per_repository_limit=100,
                             storage_gb_limit=10, complete_regional_inventory=True)

    def collect(self, *, settings=None, compartments=None, regions=("region-one",)):
        return collect_ocir({"tenancy": "tenant"}, None, regions,
                            {"ocir": self.settings if settings is None else settings,
                             "compartments": compartments})

    def test_region_collection_paginates_preserves_shared_layer_total_and_deduplicates(self):
        self.client.list_container_repositories.side_effect = [
            page(repo("one"), count=2, token="next"), page(repo("one"), repo("two", 7), count=2)]
        rows = self.collect()
        self.assertEqual([r["used"] for r in rows], [2, 2.4, 3, 7])
        self.assertEqual([r["scope"] for r in rows], ["REGION", "REGION", "one", "two"])
        self.assertTrue(all(r["status"] == "measured" and not r["eligible"] for r in rows))
        self.assertEqual(self.client.list_container_repositories.call_args_list[0].kwargs,
                         {"compartment_id": "tenant", "compartment_id_in_subtree": True})
        self.assertEqual(self.client.list_container_repositories.call_args.kwargs["page"], "next")

    def test_compartment_rows_remain_partial_but_repo_count_is_scoped(self):
        self.client.list_container_repositories.return_value = page(repo("one"))
        rows = self.collect(compartments=["team", "team"])
        self.assertEqual([r["status"] for r in rows], ["partial", "partial", "measured"])
        self.assertEqual(rows[0]["scope"], "team")
        self.client.list_container_repositories.assert_called_once_with(
            compartment_id="team", compartment_id_in_subtree=False)

    def test_root_visibility_and_allowances_require_explicit_configuration(self):
        self.client.list_container_repositories.return_value = page(repo("one", 0))
        rows = self.collect(settings={})
        self.assertEqual([r["status"] for r in rows], ["partial", "partial", "unavailable"])
        self.assertTrue(all(r["maximum"] is None for r in rows))
        self.assertEqual(rows[-1]["used"], 0)

    def test_failure_during_pagination_preserves_observed_repositories(self):
        self.client.list_container_repositories.side_effect = [
            page(repo("one"), count=5, token="next"), RuntimeError("private message")]
        rows = self.collect()
        self.assertEqual([r["status"] for r in rows], ["partial", "partial", "measured"])
        self.assertEqual([r["used"] for r in rows], [1, None, 3])
        self.assertNotIn("private message", repr(rows))

    def test_cancellation_between_repository_pages_stops_the_scan(self):
        self.client.list_container_repositories.return_value = page(count=2, token="next")

        def check_cancelled():
            if self.client.list_container_repositories.called:
                raise CancelledError()

        with self.assertRaises(CancelledError):
            collect_ocir({"tenancy": "tenant"}, None, ["east", "west"], {}, check_cancelled=check_cancelled)
        self.client.list_container_repositories.assert_called_once()
        self.factory.assert_called_once()

    def test_cancellation_during_child_discovery_skips_the_next_iam_page(self):
        denied = RuntimeError()
        denied.status = 403
        self.client.list_container_repositories.side_effect = denied
        sdk = Mock()
        list_children = sdk.identity.IdentityClient.return_value.list_compartments

        def paginate(operation, *args, **kwargs):
            operation(*args, **kwargs)
            operation(*args, page="next", **kwargs)

        def check_cancelled():
            if list_children.called:
                raise CancelledError()

        sdk.pagination.list_call_get_all_results.side_effect = paginate
        with patch.dict("sys.modules", {"oci": sdk}), self.assertRaises(CancelledError):
            collect_ocir({"tenancy": "tenant"}, None, ["east"], {}, check_cancelled=check_cancelled)
        list_children.assert_called_once()
        self.client.list_container_repositories.assert_called_once()

    def test_repeated_page_token_and_inconsistent_storage_are_never_summed(self):
        self.client.list_container_repositories.side_effect = [
            page(repo("one"), count=2, token="next"), page(repo("two"), count=2, token="next")]
        rows = self.collect()
        self.assertEqual(rows[0]["status"], "partial")
        self.assertIsNone(rows[1]["used"])
        self.client.list_container_repositories.side_effect = [
            page(repo("one"), count=2, size=10, token="next"), page(repo("two"), count=2, size=20)]
        rows = self.collect()
        self.assertEqual(rows[1]["status"], "unavailable")
        self.assertIsNone(rows[1]["used"])

    def test_region_overrides_and_unreadable_region(self):
        self.client.list_container_repositories.side_effect = [RuntimeError("denied"), page()]
        self.settings["region_overrides"] = {"region-two": {"repository_limit": 50}}
        rows = self.collect(regions=("region-one", "region-two"))
        self.assertEqual([r["status"] for r in rows], ["error", "error", "measured", "measured"])
        self.assertEqual([r["used"] for r in rows[:3]], [None, None, 0])
        self.assertEqual(rows[2]["maximum"], 50)

    def test_invalid_allowance_fails_before_scan(self):
        for setting in ({"repository_limit": True}, {"images_per_repository_limit": 0.5},
                        {"storage_gb_limit": float("nan")}, {"complete_regional_inventory": "false"}):
            with self.subTest(setting=setting), self.assertRaises(ValueError):
                self.collect(settings=setting)
        self.factory.assert_not_called()

    def test_subscription_scan_returns_only_coverage_without_querying_inventory(self):
        rows = collect_ocir({"tenancy": "tenant"}, None, ["a", "b", "a"],
                            {"subscription_id": "specific-subscription", "ocir": self.settings})
        self.assertEqual([r["region"] for r in rows], ["a", "b"])
        self.assertTrue(all(r["kind"] == "coverage" and r["status"] == "unavailable" for r in rows))
        self.assertTrue(all(r["used"] is None and r["maximum"] is None and not r["eligible"] for r in rows))
        self.assertTrue(all(r["subscription"] == "specific-subscription" for r in rows))
        self.factory.assert_not_called()

    def test_denied_default_root_discovers_deduplicated_children_once_across_regions(self):
        denied = RuntimeError()
        denied.status = 404
        self.client.list_container_repositories.side_effect = [
            page(repo("one"), count=2, token="next"), denied, page(repo("one"), repo("two")),
            denied, page(repo("one"), repo("two"))]
        sdk = Mock()
        sdk.pagination.list_call_get_all_results.return_value.data = [
            SimpleNamespace(id=value) for value in ("tenant", "team", "team")]
        with patch.dict("sys.modules", {"oci": sdk}):
            rows = self.collect(regions=["east", "west"])
        identity = sdk.identity.IdentityClient.return_value
        sdk.pagination.list_call_get_all_results.assert_called_once_with(
            identity.list_compartments, "tenant", access_level="ACCESSIBLE",
            compartment_id_in_subtree=True, lifecycle_state="ACTIVE")
        images = [(r["region"], r["scope"]) for r in rows if r["limit"] == "images-per-repository"]
        self.assertEqual(images, [("east", "one"), ("east", "two"), ("west", "one"), ("west", "two")])
        self.assertTrue(all(r["status"] == "partial" for r in rows if r["scope"] == "team"))
        root_counts = [r["status"] for r in rows if r["scope"] == "REGION" and r["limit"] == "repository-count"]
        self.assertEqual(root_counts, ["partial", "unavailable"])
        child_calls = [c for c in self.client.list_container_repositories.call_args_list
                       if c.kwargs["compartment_id"] == "team"]
        self.assertEqual(len(child_calls), 2)
        self.assertTrue(all(c.kwargs["compartment_id_in_subtree"] is False for c in child_calls))

    def test_failed_discovery_is_named_and_explicit_scopes_never_expand(self):
        denied = RuntimeError("private")
        denied.status = 403
        self.client.list_container_repositories.side_effect = denied
        with patch("pilot_ocir._visible_children", side_effect=denied) as discover:
            rows = self.collect()
            gap, = [r for r in rows if r["kind"] == "coverage"]
            self.assertEqual((gap["limit"], gap["status"]), ("compartment-discovery", "unavailable"))
            self.assertNotIn("private", gap["note"])
            discover.assert_called_once()
            discover.reset_mock()
            self.collect(compartments=["tenant", "team"])
            discover.assert_not_called()


if __name__ == "__main__":
    unittest.main()
