import importlib.util
import io
import sys
import unittest
from contextlib import ExitStack, redirect_stderr, redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import Mock, patch


SCRIPT = Path(__file__).resolve().parents[1] / "get-limits-service-usage.py"
spec = importlib.util.spec_from_file_location("limits_collector", SCRIPT)
collector = importlib.util.module_from_spec(spec)
spec.loader.exec_module(collector)


class RegionalDiscoveryTest(unittest.TestCase):
    def setUp(self):
        self.clients = {}
        for region, services in {"region-a": ["shared"], "region-b": ["local", "shared"]}.items():
            client = Mock()
            client.list_services.return_value = [SimpleNamespace(name=name) for name in services]
            client.list_limit_definitions.return_value = []
            client.list_limit_values.return_value = [
                SimpleNamespace(name="test-limit", availability_domain=None, scope_type="REGION", value=10)
            ]
            self.clients[region] = client
        identity = Mock()
        identity.list_compartments.return_value = []
        identity.list_region_subscriptions.return_value = [
            SimpleNamespace(region_name=name, status="READY") for name in self.clients
        ]

        def client_for_region(client_class, config, signer):
            if client_class is collector.oci.identity.IdentityClient:
                return identity
            return self.clients[config["region"]]

        stack = ExitStack()
        self.addCleanup(stack.close)
        config = {"tenancy": "test-tenancy", "region": "region-a"}
        stack.enter_context(patch.object(collector, "load_auth", return_value=(config, None)))
        stack.enter_context(patch.object(collector, "create_client", side_effect=client_for_region))
        stack.enter_context(patch.object(collector, "paged", side_effect=lambda call, *a, **kw: call(*a, **kw)))

    def scan(self, *arguments):
        stdout, stderr = io.StringIO(), io.StringIO()
        with patch.object(sys, "argv", [str(SCRIPT), *arguments]), redirect_stdout(stdout), redirect_stderr(stderr):
            status = collector.main()
        return status, stdout.getvalue(), stderr.getvalue()

    def queried(self, region):
        return [call.kwargs["service_name"] for call in self.clients[region].list_limit_values.call_args_list]

    def test_scan_all_subscribed_regions(self):
        status, output, _ = self.scan("--region", "all")
        self.assertEqual(status, 0)
        self.assertEqual(self.queried("region-a"), ["shared"])
        self.assertEqual(self.queried("region-b"), ["local", "shared"])
        self.assertRegex(output, r"region-b\s+local\s+test-limit")

    def test_service_list_and_file_include_second_region(self):
        regions = ["--region", "region-a,region-b"]
        self.assertEqual(self.scan(*regions, "--list-services"), (0, "local\nshared\n", ""))
        with TemporaryDirectory() as tmp:
            selected = Path(tmp) / "services.conf"
            selected.write_text("local\n", encoding="utf-8")
            self.assertEqual(self.scan(*regions, "--services-file", str(selected))[0], 0)
            self.assertEqual(self.queried("region-a"), [])
            self.assertEqual(self.queried("region-b"), ["local"])
            selected.write_text("unknown\n", encoding="utf-8")
            self.assertEqual(self.scan(*regions, "--services-file", str(selected))[0], 1)

    def test_single_region_and_explicit_service(self):
        self.assertEqual(self.scan("--list-services"), (0, "shared\n", ""))
        self.assertEqual(self.scan("--region", "all", "--service", "explicit")[0], 0)
        for region in self.clients:
            self.assertEqual(self.queried(region), ["explicit"])

    def test_failed_catalog_preserves_other_regions_results(self):
        self.clients["region-a"].list_services.side_effect = RuntimeError("catalog unavailable")
        with TemporaryDirectory() as tmp:
            status, _, errors = self.scan("--region", "all", "--csv", str(Path(tmp) / "limits.csv"))
            self.assertEqual(status, 1)
            self.assertIn("region-a", errors)
            self.assertEqual(self.queried("region-b"), ["local", "shared"])
            self.assertEqual([p.name for p in Path(tmp).iterdir()], ["limits-region-b.csv"])


if __name__ == "__main__":
    unittest.main()
