from collections import Counter, defaultdict
from concurrent.futures import CancelledError, ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
import re
from threading import Barrier, Event, Lock, get_ident
from types import SimpleNamespace as Model
import unittest
from unittest.mock import Mock, patch

import pilot_collect


class MockLimitsAPI:
    """A two-region catalog with independent native lookups and duplicate GLOBAL values."""

    def __init__(self, workers, handler=None):
        self.workers = workers
        self.handler = handler
        self.lock = Lock()
        self.active = self.peak = 0
        self.calls = Counter()
        self.client_threads = defaultdict(set)
        self.attempts = []
        self.progress = []
        self.details = []
        self.callback = Mock(side_effect=self.progress.append)
        self.callback.detail.side_effect = self.details.append

    def client(self, config, **kwargs):
        region = config["region"]
        entries = [("shared", "GLOBAL", None), ("capacity", "AD", "zone-a"),
                   ("capacity", "AD", "zone-b"), ("private\nlimit", "REGION", None),
                   *[(f"limit-{i}", "REGION", None) for i in range(12)]]
        values = [Model(name=n, scope_type=s, availability_domain=d, value=200) for n, s, d in entries]
        defs = [Model(name=n, scope_type=s, is_resource_availability_supported=True,
                      is_eligible_for_limit_increase=True, is_deprecated=False) for n, s, _ in entries]
        instance = Mock()
        instance.list_services.return_value = [Model(name="example")]
        instance.list_limit_definitions.return_value = defs
        instance.list_limit_values.return_value = values

        def get(service, name, compartment, **params):
            key = (region, name, params.get("availability_domain"), compartment)
            with self.lock:
                self.active += 1
                self.peak = max(self.peak, self.active)
                self.calls[key] += 1
                self.client_threads[instance].add(get_ident())
                seq = len(self.attempts)
                self.attempts.append(key)
            try:
                if self.handler:
                    self.handler(key, seq, params)
                return Model(data=Model(used=11, fractional_usage=None, effective_quota_value=180))
            finally:
                with self.lock:
                    self.active -= 1

        instance.get_resource_availability.side_effect = get
        return instance

    def collect(self, regions=("east", "west"), **extra):
        cfg = {"tenancy": "tenancy", "region": "east"}
        options = {"services": ["example"], "compartments": ["tenancy", "team"], "workers": self.workers, **extra}
        with patch("pilot_parallel.START_INTERVAL", 0.0), \
             patch.object(pilot_collect.oci.limits, "LimitsClient", side_effect=self.client), \
             patch.object(pilot_collect, "_all_pages", side_effect=lambda method, *a, **kw: method(*a, **kw)):
            return pilot_collect.collect_limits(cfg, None, regions, options, self.callback)


class ParallelScanTest(unittest.TestCase):
    def test_worker_ceiling_and_ordered_equivalence_with_global_deduplication(self):
        workers = 3
        started = Barrier(workers, timeout=3)
        second_finished = Event()

        def overlap_first_reads(key, seq, params):
            if seq < workers:
                started.wait()
                if seq == 1:
                    second_finished.set()
                if seq == 0:
                    second_finished.wait(3)

        parallel = MockLimitsAPI(workers, overlap_first_reads)
        serial = MockLimitsAPI(1)
        expected = serial.collect()
        actual = parallel.collect()
        self.assertEqual(parallel.peak, workers)
        self.assertEqual(serial.peak, 1)
        self.assertEqual(actual, expected)
        self.assertEqual(parallel.calls, serial.calls)
        self.assertFalse(any(region == "west" and name == "shared" for region, name, _, _ in parallel.calls))
        self.assertTrue(all(len(threads) == 1 for threads in parallel.client_threads.values()))
        messages = "\n".join(parallel.progress + parallel.details)
        self.assertNotIn("private\nlimit", messages)
        self.assertNotIn("ocid1.", messages)
        counts = [(int(done), int(total), int(active)) for done, total, active in re.findall(
            r"(\d+)/(\d+) availability reads completed; (\d+) in flight", messages)]
        self.assertTrue(counts)
        self.assertTrue(all(done <= total and active <= workers for done, total, active in counts))
        self.assertTrue(any(done == total and active == 0 for done, total, active in counts))

    def test_denied_root_lookup_falls_back_only_to_visible_compartments(self):
        def root_denied(key, seq, params):
            if key[-1] == "tenancy":
                raise pilot_collect.oci.exceptions.ServiceError(404, "NotAuthorizedOrNotFound", {},
                                                                "ocid1.private.hidden")

        identity = Mock()
        identity.list_compartments.return_value = [Model(id="visible-child")]
        serial, parallel = MockLimitsAPI(1, root_denied), MockLimitsAPI(3, root_denied)
        with patch.object(pilot_collect.oci.identity, "IdentityClient", return_value=identity):
            expected = serial.collect(("east",), compartments=[])
            identity.list_compartments.reset_mock()
            result = parallel.collect(("east",), compartments=[])
            identity.list_compartments.assert_called_once()
        self.assertEqual(expected, result)
        self.assertEqual(serial.calls, parallel.calls)
        self.assertTrue(any(r["compartment"] == "visible-child" and r["status"] == "measured" for r in result))
        self.assertTrue(any(r["compartment"] == "tenancy" and r["status"] == "unavailable" for r in result))
        self.assertFalse(any("ocid1.private" in r.get("note", "") for r in result))

    def test_keyboard_interrupt_stops_scheduling_new_limit_reads(self):
        started = Barrier(3, timeout=3)
        let_running_finish = Event()

        def interrupt_first_wave(key, seq, params):
            if seq < 3:
                started.wait()
                if seq == 0:
                    raise KeyboardInterrupt
                let_running_finish.wait(0.25)

        api = MockLimitsAPI(3, interrupt_first_wave)
        try:
            with self.assertRaises(KeyboardInterrupt):
                api.collect(("east",), compartments=["tenancy"])
        finally:
            let_running_finish.set()
        self.assertEqual(len(api.attempts), 3)

    def test_a_throttled_region_keeps_coverage_rows_and_the_next_region_proceeds(self):
        import pilot_parallel

        def throttle_east(key, seq, params):
            if key[0] == "east":
                raise pilot_collect.oci.exceptions.ServiceError(
                    429, "TooManyRequests", {"retry-after": str(int(pilot_parallel.MAX_WAIT) + 1)},
                    "ocid1.private.do-not-log")

        api = MockLimitsAPI(3, throttle_east)
        rows = api.collect(compartments=["tenancy"])
        east = [r for r in rows if r["region"] == "east"]
        west = [r for r in rows if r["region"] == "west"]
        self.assertTrue(east and west)
        self.assertTrue(all(r["status"] == "error" and r["used"] is None for r in east))
        self.assertTrue(all(r["status"] == "measured" for r in west))
        self.assertLessEqual(sum(n for key, n in api.calls.items() if key[0] == "east"), 3)
        notices = "\n".join(api.progress + api.details)
        self.assertIn("429", notices)
        self.assertNotIn("ocid1.private", notices)
        self.assertFalse(any("ocid1.private" in r["note"] for r in rows))


class ThrottleTest(unittest.TestCase):
    def setUp(self):
        import pilot_parallel

        self.parallel = pilot_parallel
        self.clock = 0.0
        self.started = []
        self.outcomes = []
        self.client = Mock()
        self.client.get_resource_availability.side_effect = self.attempt
        jitter = patch.object(pilot_parallel.random, "uniform", return_value=0)
        jitter.start()
        self.addCleanup(jitter.stop)
        self.reader = pilot_parallel.NativeReader(lambda: self.client, 3, clock=lambda: self.clock, wait=self.wait)

    def wait(self, duration):
        self.assertGreater(duration, 0)
        self.clock += duration

    def attempt(self, *_args, **kwargs):
        self.started.append(self.clock)
        self.assertIsInstance(kwargs["retry_strategy"], pilot_collect.oci.retry.NoneRetryStrategy)
        result = self.outcomes.pop(0)
        if isinstance(result, Exception):
            raise result
        return result

    def read(self, name):
        return self.reader.get_resource_availability("example", name, "tenancy")

    @staticmethod
    def error(status, headers=None):
        return pilot_collect.oci.exceptions.ServiceError(status, "TooManyRequests" if status == 429 else "Denied",
                                                        headers or {}, "private response message")

    def test_429_retries_after_server_cooldown_and_subsequent_reads_stay_paced(self):
        reply = object()
        self.outcomes = [self.error(429, {"Retry-After": "7"}), reply, reply]
        self.assertIs(self.read("first"), reply)
        self.assertEqual(self.reader.capacity, 1)
        self.assertIs(self.read("second"), reply)
        self.assertEqual(len(self.started), 3)
        self.assertGreaterEqual(self.started[1] - self.started[0], 7)
        self.assertGreaterEqual(self.started[2] - self.started[1], self.parallel.THROTTLED_INTERVAL)

    def test_exhausted_429_aborts_later_regional_reads_without_hitting_the_api(self):
        self.reader.progress = Mock()
        attempts = self.parallel.MAX_ATTEMPTS
        self.outcomes = [self.error(429) for _ in range(attempts)]
        with self.assertRaises(pilot_collect.oci.exceptions.ServiceError):
            self.read("first")
        self.assertEqual(len(self.started), attempts)
        gaps = [b - a for a, b in zip(self.started, self.started[1:])]
        for index, delay in enumerate(gaps):
            self.assertGreaterEqual(delay, self.parallel.BASE_BACKOFF * 2 ** index)
        with self.assertRaises(self.parallel.AvailabilityThrottled) as skipped:
            self.read("later")
        self.assertEqual(skipped.exception.status, 429)
        self.assertEqual(len(self.started), attempts)
        self.assertEqual(self.reader.progress.record_429.call_count, attempts)

    def test_oversized_retry_after_stops_without_violating_server_cooldown(self):
        self.outcomes = [self.error(429, {"retry-after": str(int(self.parallel.MAX_WAIT) + 60)})]
        with self.assertRaises(pilot_collect.oci.exceptions.ServiceError):
            self.read("first")
        with self.assertRaises(self.parallel.AvailabilityThrottled):
            self.read("later")
        self.assertEqual(len(self.started), 1)
        self.assertEqual(self.started[0], self.clock)

    def test_cancelled_prefetch_propagates_without_more_reads(self):
        keys = [("example", f"limit-{i}", "root", None, None) for i in range(24)]

        def stop(*args, **kwargs):
            self.reader.cancel()
            raise CancelledError()

        self.client.get_resource_availability.side_effect = stop
        with self.assertRaises(CancelledError):
            self.parallel.prefetch(keys, self.reader, None, "")
        self.assertGreaterEqual(self.client.get_resource_availability.call_count, 1)
        self.assertLessEqual(self.client.get_resource_availability.call_count, self.reader.capacity)

    def test_retry_after_parses_http_date_and_ignores_malformed_header(self):
        future = datetime.now(timezone.utc).replace(microsecond=0) + timedelta(seconds=20)
        interval = self.parallel._retry_after({"ReTrY-AfTeR": format_datetime(future, usegmt=True)})
        self.assertGreaterEqual(interval, 18)
        self.assertLessEqual(interval, 20)
        self.assertIsNone(self.parallel._retry_after({"Retry-After": "not-a-date"}))
        self.assertIsNone(self.parallel._retry_after({}))

    def test_permission_error_does_not_trigger_retry_or_reduce_worker_count(self):
        reply = object()
        self.outcomes = [self.error(403), reply]
        with self.assertRaises(pilot_collect.oci.exceptions.ServiceError):
            self.read("denied")
        self.assertEqual(self.reader.capacity, 3)
        self.assertIs(self.read("allowed"), reply)
        self.assertEqual(len(self.started), 2)

    def test_cancellation_wakes_a_reader_waiting_on_a_long_retry_after(self):
        waiting = Event()
        client = Mock()
        client.get_resource_availability.side_effect = self.error(429, {"Retry-After": "40"})
        reader = self.parallel.NativeReader(lambda: client, 2)

        def interrupted_wait(delay):
            waiting.set()
            reader.changed.wait(delay)

        reader.wait = interrupted_wait
        with ThreadPoolExecutor(max_workers=1) as worker:
            result = worker.submit(reader.get_resource_availability, "example", "limit", "tenancy")
            try:
                self.assertTrue(waiting.wait(2), "SDK read never entered the cooldown")
            finally:
                reader.cancel()
            with self.assertRaises(CancelledError):
                result.result(timeout=2)
        client.get_resource_availability.assert_called_once()
