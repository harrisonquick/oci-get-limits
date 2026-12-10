import unittest
from concurrent.futures import CancelledError
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import patch

import pilot_email as email


END = datetime(2026, 1, 20, 14, tzinfo=timezone.utc)


def series(hours=24, value=1):
    return [SimpleNamespace(aggregated_datapoints=[
        SimpleNamespace(timestamp=END - timedelta(hours=offset), value=value)
        for offset in range(hours)])]


class EmailEstimateTest(unittest.TestCase):
    def setUp(self):
        self.config = {"tenancy": "tenant"}
        self.settings = {"enabled": True, "complete_regional_visibility": True,
                         "daily_limits": {"region-a": 50}}
        for name in ("_window_end", "_client", "_query"):
            patcher = patch.object(email, name)
            setattr(self, name, patcher.start())
            self.addCleanup(patcher.stop)
        self._window_end.return_value = END
        self._query.return_value = series()

    def collect(self, native=(), **options):
        return email.collect_email(self.config, None, ["region-a"], {"email": self.settings, **options}, native)

    def native(self, **kwargs):
        row = dict(tenancy="tenant", region="region-a", service="email", kind="service_limit",
                   limit="max-emails-day", status="unavailable", compartment="tenant", maximum=30)
        return dict(row, **kwargs)

    def test_no_cloud_calls_when_disabled_or_already_measured(self):
        self.assertEqual(self.collect([self.native(status="measured", used=5)]), [])
        self.settings = {}
        self.assertEqual(self.collect(), [])
        self._client.assert_not_called()

    def test_one_root_query_uses_24_disjoint_hourly_buckets_and_native_allowance(self):
        self.settings["compartments"] = ["tenant", "team", "tenant"]
        data = series(25)
        data[0].aggregated_datapoints.append(data[0].aggregated_datapoints[0])
        self._query.return_value = data
        row, = self.collect([self.native()])
        self.assertEqual((row["status"], row["used"], row["maximum"]), ("measured", 24, 30))
        self.assertEqual((row["kind"], row["eligible"], row["sample_at"]), ("estimate", False, END.isoformat()))
        self.assertEqual(self._query.call_args.args[1:], ("tenant", "tenant", END - timedelta(hours=24), END))

    def test_child_compartments_are_consolidated_only_after_attested_coverage(self):
        self.settings["compartments"] = ["team-a", "team-b", "team-a"]
        self.settings.pop("complete_regional_visibility")
        row, = self.collect([self.native(kind="compartment_quota", maximum=1)])
        self.assertEqual((row["status"], row["used"], row["maximum"]), ("partial", 48, 50))
        self.assertEqual([c.args[1] for c in self._query.call_args_list], ["team-a", "team-b"])

    def test_missing_or_partial_hours_do_not_resolve_to_measured_zero(self):
        self._query.return_value = []
        row, = self.collect()
        self.assertEqual((row["status"], row["used"]), ("unavailable", None))
        self._query.return_value = series(18)
        row, = self.collect()
        self.assertEqual((row["status"], row["used"]), ("partial", 18))
        self._query.return_value = series(value=0)
        row, = self.collect()
        self.assertEqual((row["status"], row["used"]), ("measured", 0))

    def test_partial_metric_read_preserves_observed_volume(self):
        self.settings["compartments"] = ["team-a", "team-b"]
        self._query.side_effect = [series(), RuntimeError("private message")]
        row, = self.collect()
        self.assertEqual((row["status"], row["used"]), ("partial", 24))
        self.assertNotIn("private message", row["note"])

    def test_cancellation_between_compartments_stops_further_queries(self):
        self.settings["compartments"] = ["team-a", "team-b"]

        def check_cancelled():
            if self._query.called:
                raise CancelledError()

        with self.assertRaises(CancelledError):
            email.collect_email(self.config, None, ["region-a", "region-b"], {"email": self.settings}, [],
                                check_cancelled=check_cancelled)
        self._client.assert_called_once()
        self._query.assert_called_once()

    def test_different_series_unknown_allowance_and_subscription_are_unactionable(self):
        self._query.return_value = series() + series()
        row, = self.collect()
        self.assertEqual((row["status"], row["used"]), ("error", None))
        self._query.return_value = series()
        row, = self.collect([self.native(maximum=20), self.native(maximum=22)])
        self.assertEqual((row["status"], row["used"], row["maximum"]), ("unavailable", 24, None))
        self._query.reset_mock()
        row, = self.collect(subscription_id="one-subscription")
        self.assertEqual(row["status"], "unavailable")
        self._query.assert_not_called()


if __name__ == "__main__":
    unittest.main()
