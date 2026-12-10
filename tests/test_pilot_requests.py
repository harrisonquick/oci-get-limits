import argparse
from datetime import datetime, timedelta, timezone
import contextlib
import io
import json
import sqlite3
import tempfile
import unittest
from types import SimpleNamespace as NS
from unittest.mock import Mock, patch

import pilot_requests as requests


def response(data, next_page=None):
    return NS(data=data, headers={"opc-next-page": next_page} if next_page else {})


class RequestTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.tenant = "ocid1.tenancy.oc1..example"
        self.region = "example-1"
        self.obs = dict(tenancy=self.tenant, compartment=self.tenant, service="compute", limit="example",
                        region=self.region, api_region=self.region, scope=self.region, scope_type="REGION",
                        availability_domain=None, subscription=None, kind="service_limit",
                        used=80, maximum=100, status="measured", eligible=True)
        self.ident = requests.save_draft(self.db, self.obs, 160, "Approved growth plan")
        self.args = argparse.Namespace(request_command="submit", draft_id=self.ident)
        self.definition = NS(service_name="compute", name="example", scope_type="REGION",
                             is_eligible_for_limit_increase=True, is_resource_availability_supported=True,
                             is_deprecated=False)
        self.maximum = NS(name="example", scope_type="REGION", availability_domain=None, value=100)
        self.usage = NS(fractional_usage=80.5, used=81, effective_quota_value=None)
        self.limits = Mock()
        self.limits.list_limit_definitions.return_value = response([self.definition])
        self.limits.list_limit_values.return_value = response([self.maximum])
        self.limits.get_resource_availability.return_value = response(self.usage)
        self.client = Mock()
        self.client.list_limits_increase_requests.return_value = response(NS(items=[]))
        self.client.list_limits_increase_questions.return_value = response(NS(items=[]))
        self.item = NS(service_name="compute", limit_name="example", region=self.region, scope=None,
                       value=160, lifecycle_state="IN_PROGRESS")
        self.remote = NS(id="fake-request", lifecycle_state="IN_PROGRESS", limits_increase_item_requests=[self.item])
        self.client.create_limits_increase_request.return_value = response(self.remote)
        self.client.get_limits_increase_request.return_value = response(self.remote)
        models = NS(CreateLimitsIncreaseRequestDetails=NS, CreateLimitsIncreaseItemRequestDetails=NS,
                    LimitsIncreaseItemQuestionRequest=NS)
        oci = NS(regions=NS(REGION_REALMS={self.region: "oc1"}), limits=NS(LimitsClient=lambda c: self.limits),
                 limits_increase=NS(LimitsIncreaseClient=lambda c: self.client, models=models),
                 retry=NS(NoneRetryStrategy=object))
        self.loaded = (oci, dict(tenancy=self.tenant, user="user-A"), None)

    def run_flow(self, answers=None):
        reader = Mock(side_effect=answers if answers is not None else [f"SUBMIT {self.ident}"])
        with contextlib.redirect_stdout(io.StringIO()):
            requests._request(self.db, self.args, self.loaded, reader)

    def test_request_path_uses_submission_scope_and_measured_evidence(self):
        region = "us-ashburn-1"
        measured = dict(self.obs, region=region, api_region=region, scope=region)
        for changes, expected in [
            ({}, "pilot"),
            (dict(scope_type="GLOBAL", scope=self.tenant, region="GLOBAL"), "pilot"),
            (dict(scope_type="AD", scope="example:AD-1", availability_domain="example:AD-1"), "pilot"),
            (dict(effective_quota_value=100), "pilot"),
            (dict(effective_quota_value=60), "unavailable"),
            (dict(region="unknown-region", scope="unknown-region"), "unavailable"),
            (dict(scope_type="GLOBAL", scope=self.tenant, region="GLOBAL", api_region=None), "unavailable"),
            (dict(scope_type="AD", scope="example:AD-1", availability_domain=None), "unavailable"),
            (dict(tenancy="ocid1.tenancy.oc2..example", compartment="ocid1.tenancy.oc2..example"), "unavailable"),
            (dict(tenancy="demo", compartment="demo"), "unavailable"),
            (dict(compartment="child"), "unavailable"),
            (dict(external_location="external"), "unavailable"),
            (dict(eligible=None), "unavailable"),
            (dict(status="unavailable", used=None), "unavailable"),
        ]:
            with self.subTest(changes=changes):
                self.assertEqual(requests.request_path(dict(measured, **changes)), expected)

    def test_manual_increase_requires_a_documented_service_and_limit(self):
        gateway = dict(self.obs, service="vcn", limit="nat-gateway-count", scope_type="PER_VCN",
                       scope="vcn-1", kind="inventory", eligible=False, status="partial", lower_bound=True)
        for changes, expected in [
            ({}, "manual"),
            (dict(limit="internet-gateway-count"), "fixed"),
            (dict(limit="other-gateway-count"), "unavailable"),
            (dict(service="other"), "unavailable"),
            (dict(kind="compartment_quota"), "unavailable"),
            (dict(kind="coverage"), "unavailable"),
        ]:
            with self.subTest(changes=changes):
                self.assertEqual(requests.request_path(dict(gateway, **changes)), expected)

    def test_offline_dashboard_reuses_verified_submission_method(self):
        region = "us-ashburn-1"
        row = dict(self.obs, scope=region, region=region)
        row["request_path"] = requests.request_path(row)
        with patch.dict("sys.modules", {"oci.regions": None}):
            self.assertEqual(requests.request_path(row), "pilot")
            self.assertEqual(requests.request_path(dict(row, status="stale")), "unavailable")

    def test_live_region_subscription_count_uses_iam_pagination(self):
        name = "subscribed-region-count"
        obs = dict(self.obs, service="regions", limit=name, region="GLOBAL", scope_type="GLOBAL", scope=self.tenant)
        self.definition.service_name, self.definition.name, self.definition.scope_type = "regions", name, "GLOBAL"
        self.definition.is_resource_availability_supported = False
        self.maximum.name, self.maximum.scope_type = name, "GLOBAL"
        with patch("pilot_collect.oci.identity.IdentityClient") as factory, patch("pilot_collect._all_pages") as pages:
            pages.return_value = [NS(region_name="a", status="READY"), NS(region_name="b", status="READY")]
            self.assertEqual(requests._live(self.limits, obs, self.loaded[1]), (100, 2, None))
            pages.assert_called_once_with(factory.return_value.list_region_subscriptions, self.tenant)

    def list_remote(self, ours=False, page_two=False):
        summary = NS(id=self.remote.id, compartment_id=self.tenant, subscription_id=None, lifecycle_state="IN_PROGRESS",
                     display_name=f"Limit increase {self.ident}" if ours else "Another operator's request",
                     freeform_tags={"limit-monitor-draft": self.ident} if ours else {})
        def listing(tenant, **kwargs):
            if page_two and not kwargs.get("page"):
                return response(NS(items=[]), next_page="2")
            return response(NS(items=[summary]))
        self.client.list_limits_increase_requests.side_effect = listing

    def test_cli_local_draft_is_immutable_and_needs_no_credentials(self):
        self.db.execute("CREATE TABLE observations(id TEXT PRIMARY KEY, data TEXT)")
        self.db.execute("INSERT INTO observations VALUES(?,?)", ("row", json.dumps(self.obs)))
        commands = argparse.ArgumentParser()
        requests.add_request_commands(commands.add_subparsers())
        args = commands.parse_args(["draft", "row", "--total", "160", "--reason", "Approved growth plan"])
        loader = Mock()
        stdout = io.StringIO()
        with contextlib.redirect_stdout(stdout):
            self.assertEqual(requests.run_request_command(args, self.db, loader), 0)
        self.assertEqual(stdout.getvalue().strip(), self.ident)
        loader.assert_not_called()
        self.assertNotEqual(self.ident, requests.save_draft(self.db, self.obs, 161, "Approved growth plan"))
        for change in ({"eligible": False}, {"status": "stale"}, {"kind": "compartment_quota"},
                       {"compartment": "child"}, {"maximum": None}, {"scope": "wrong-region"}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                requests.save_draft(self.db, dict(self.obs, **change), 165, "Growth plan")

    def test_explicit_approval_builds_sdk_schema_and_records_id(self):
        question = NS(id="q1", service="compute", limit_name="example", question_text="Choose phase",
                      question_type="RADIO", options={"prod": "Production"}, is_required=True)
        self.client.list_limits_increase_questions.return_value = response(NS(items=[question]))
        self.run_flow(["prod", f"SUBMIT {self.ident}"])
        args, kwargs = self.client.create_limits_increase_request.call_args
        p = args[0]
        self.assertEqual((p.compartment_id, p.justification), (self.tenant, "Approved growth plan"))
        self.assertEqual(len(kwargs["opc_retry_token"]), 36)
        item = p.limits_increase_item_requests[0]
        self.assertEqual((item.value, item.region, item.scope), (160, self.region, None))
        self.assertEqual(vars(item.questionnaire_response[0]), {"id": "q1", "question_response": "prod"})
        self.assertEqual(self.db.execute("SELECT state,remote_id FROM increase_drafts").fetchone(), ("submitted", "fake-request"))
        self.run_flow([])  # Existing draft can only be polled.
        self.client.create_limits_increase_request.assert_called_once()

    def test_documented_fixed_limit_blocks_both_new_drafts_and_legacy_submissions(self):
        basic = dict(self.obs, service="container-engine", limit="cluster-count", eligible=True)
        with self.assertRaisesRegex(ValueError, "basic Kubernetes clusters"):
            requests.save_draft(self.db, basic, 160, "Capacity")
        with patch.dict(requests.FIXED_LIMITS, clear=True):
            self.args.draft_id = self.ident = requests.save_draft(self.db, basic, 160, "Existing draft")
        with self.assertRaisesRegex(ValueError, "basic Kubernetes clusters"):
            self.run_flow()
        self.limits.get_resource_availability.assert_not_called()
        self.client.create_limits_increase_request.assert_not_called()
        self.assertEqual(self.db.execute("SELECT state,remote_id FROM increase_drafts WHERE id=?",
                                         (self.ident,)).fetchone(), ("draft", None))

    def test_collector_to_draft_contract_for_each_geographic_scope(self):
        # Import the collector in an offline process without requiring an OCI install.
        import importlib.util
        import sys
        from pathlib import Path
        spec = importlib.util.spec_from_file_location("pilot_collect_contract", Path(requests.__file__).with_name("pilot_collect.py"))
        collector = importlib.util.module_from_spec(spec)
        offline_sdk = NS(limits=NS(LimitsClient=lambda c: self.limits),
                         pagination=NS(list_call_get_all_results=lambda op, *args, **kw: op(*args, **kw)))
        with patch.dict(sys.modules, {"oci": offline_sdk}):
            spec.loader.exec_module(collector)
        self.limits.list_services.return_value = response([NS(name="compute")])
        for typ, ad in (("REGION", None), ("AD", "EX:AD-1"), ("GLOBAL", None)):
            self.definition.scope_type = self.maximum.scope_type = typ
            self.maximum.availability_domain = ad
            rows = collector.collect_limits(dict(tenancy=self.tenant, region=self.region), None, [self.region],
                                            {"services": ["compute"], "compartments": [self.tenant]})
            observation = next(r for r in rows if r["kind"] == "service_limit" and r["limit"] == "example")
            ident = requests.save_draft(self.db, observation, 160, "Approved growth plan")
            self.args.draft_id = self.ident = ident
            self.run_flow()
            payload = self.client.create_limits_increase_request.call_args.args[0]
            self.assertEqual(payload.limits_increase_item_requests[0].scope, ad)
            self.assertEqual(payload.limits_increase_item_requests[0].region, self.region)

    def test_declined_wrong_profile_and_service_ineligible_never_create(self):
        with self.assertRaisesRegex(ValueError, "Approval"):
            self.run_flow(["yes"])
        self.definition.is_eligible_for_limit_increase = False
        with self.assertRaisesRegex(ValueError, "eligible"):
            self.run_flow([])
        self.loaded[1]["tenancy"] = "wrong-tenancy"
        with self.assertRaisesRegex(ValueError, "profile"):
            self.run_flow([])
        self.client.create_limits_increase_request.assert_not_called()

    def test_scope_routes_for_ad_global_and_noncommercial_realms(self):
        ad = dict(self.obs, scope_type="AD", scope="EX:AD-2", availability_domain="EX:AD-2")
        self.args.draft_id = self.ident = requests.save_draft(self.db, ad, 160, "Growth")
        self.definition.scope_type = self.maximum.scope_type = "AD"
        self.maximum.availability_domain = "EX:AD-2"
        self.run_flow()
        p = self.client.create_limits_increase_request.call_args.args[0]
        self.assertEqual(p.limits_increase_item_requests[0].scope, "EX:AD-2")
        self.assertEqual(self.limits.get_resource_availability.call_args.kwargs, {"availability_domain": "EX:AD-2"})
        glob = dict(self.obs, scope_type="GLOBAL", scope=self.tenant, region="GLOBAL")
        requests.save_draft(self.db, glob, 160, "Growth")
        self.assertEqual(requests._clients(self.loaded, glob)[3], self.region)
        self.loaded[0].regions.REGION_REALMS[self.region] = "oc2"
        with self.assertRaisesRegex(ValueError, "government"):
            requests._clients(self.loaded, glob)

    def test_concurrent_approval_is_refused_when_evidence_changes(self):
        self.limits.get_resource_availability.side_effect = [
            response(self.usage), response(NS(fractional_usage=94.5, used=95, effective_quota_value=None))]
        with self.assertRaisesRegex(ValueError, "during approval"):
            self.run_flow()
        self.client.create_limits_increase_request.assert_not_called()

    def test_quota_changed_max_and_unmeasurable_never_create(self):
        self.usage.effective_quota_value = 60
        with self.assertRaisesRegex(ValueError, "quota"):
            self.run_flow([])
        self.usage.effective_quota_value = None
        self.maximum.value = 200
        with self.assertRaisesRegex(ValueError, "changed"):
            self.run_flow([])
        self.maximum.value = 100
        self.usage.fractional_usage = self.usage.used = None
        with self.assertRaisesRegex(ValueError, "measurement"):
            self.run_flow([])
        self.client.create_limits_increase_request.assert_not_called()

    def test_all_pages_of_open_requests_checked(self):
        self.list_remote(page_two=True)
        with self.assertRaisesRegex(ValueError, "open request"):
            self.run_flow([])
        self.client.create_limits_increase_request.assert_not_called()

    def test_unknown_outcome_blocks_all_local_drafts_and_reconciles_by_immutable_tag(self):
        self.client.create_limits_increase_request.side_effect = TimeoutError("network")
        with self.assertRaisesRegex(ValueError, "unknown"):
            self.run_flow()
        with self.assertRaisesRegex(ValueError, "unknown"):
            self.run_flow([])
        original = self.ident
        self.args.draft_id = self.ident = requests.save_draft(self.db, self.obs, 175, "Updated plan")
        with self.assertRaisesRegex(ValueError, "Another local draft"):
            self.run_flow()
        self.args.request_command = "request-status"
        self.args.draft_id = self.ident = original
        self.list_remote(ours=True)
        self.run_flow([])
        self.client.create_limits_increase_request.assert_called_once()
        self.assertEqual(self.db.execute("SELECT state FROM increase_drafts WHERE id=?", (original,)).fetchone()[0], "submitted")

    def make_uncertain(self, age=20):
        self.client.create_limits_increase_request.side_effect = TimeoutError("connection dropped")
        with self.assertRaisesRegex(ValueError, "unknown"):
            self.run_flow()
        with self.db:
            raw, = self.db.execute("SELECT approval FROM increase_drafts WHERE id=?", (self.ident,)).fetchone()
            approval = json.loads(raw)
            approval["time"] = (datetime.now(timezone.utc) - timedelta(minutes=age)).isoformat()
            self.db.execute("UPDATE increase_drafts SET approval=? WHERE id=?", (json.dumps(approval), self.ident))
        self.args.request_command = "recover"
        return approval

    def test_recovery_requires_independent_evidence_and_new_approval(self):
        audit = self.make_uncertain()
        with self.assertRaisesRegex(ValueError, "Release"):
            self.run_flow([""])
        with self.assertRaisesRegex(ValueError, "Release"):
            self.run_flow(["Verified non-dispatch", "no"])
        self.run_flow(["Verified non-dispatch", f"RELEASE {self.ident}"])
        old_token, verified_by, evidence = self.db.execute(
            "SELECT prior_token,verified_by,evidence FROM increase_recoveries").fetchone()
        self.assertEqual((old_token, verified_by, evidence), (audit["opc_request_id"], "user-A", "Verified non-dispatch"))
        new_token, state = self.db.execute("SELECT token,state FROM increase_drafts").fetchone()
        self.assertNotEqual(new_token, old_token)
        self.assertEqual(state, "draft")
        self.client.create_limits_increase_request.assert_called_once()
        self.args.request_command = "submit"
        with self.assertRaisesRegex(ValueError, "Approval"):
            self.run_flow(["no"])
        self.client.create_limits_increase_request.side_effect = None
        self.run_flow()
        self.assertEqual(self.client.create_limits_increase_request.call_args.kwargs["opc_retry_token"], new_token)

    def test_recovery_refuses_wrong_owner_grace_and_other_open_requests(self):
        self.make_uncertain(age=0)
        self.loaded[1]["user"] = "different-user"
        with self.assertRaisesRegex(ValueError, "original submission"):
            self.run_flow([])
        self.loaded[1]["user"] = "user-A"
        with self.assertRaisesRegex(ValueError, "again after"):
            self.run_flow([])
        self.list_remote()
        with self.assertRaisesRegex(ValueError, "open request"):
            self.run_flow([])
        self.list_remote(ours=True)
        self.run_flow([])
        self.assertEqual(self.db.execute("SELECT remote_id FROM increase_drafts").fetchone()[0], self.remote.id)
        self.client.create_limits_increase_request.assert_called_once()

    def test_release_cannot_race_a_create_on_another_connection(self):
        with tempfile.TemporaryDirectory() as d:
            import pathlib
            db_path = pathlib.Path(d) / "state.sqlite3"
            a, b = sqlite3.connect(db_path), sqlite3.connect(db_path)
            self.addCleanup(a.close)
            self.addCleanup(b.close)
            with requests._dispatch_lock(a):
                with self.assertRaisesRegex(ValueError, "in progress"), requests._dispatch_lock(b):
                    self.fail("Both processes acquired the dispatch lock")
            with requests._dispatch_lock(b):
                pass

    def test_negative_quota_sentinel_does_not_block_submission(self):
        self.usage.effective_quota_value = -1
        self.run_flow()
        self.client.create_limits_increase_request.assert_called_once()

    def test_interactive_terminal_required(self):
        with patch("sys.stdin.isatty", return_value=False), self.assertRaisesRegex(ValueError, "interactive terminal"):
            requests._request(self.db, self.args, self.loaded, input)
        self.client.create_limits_increase_request.assert_not_called()


if __name__ == "__main__":
    unittest.main()
