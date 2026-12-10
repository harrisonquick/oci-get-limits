from concurrent.futures import CancelledError, ThreadPoolExecutor
from contextvars import ContextVar
from threading import Barrier, Event, Lock, get_ident
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import oci

from inventory_parallel import InventoryExecutor, InventoryThrottled


def page(items, next_page=None):
    return SimpleNamespace(data=SimpleNamespace(items=items), headers={"opc-next-page": next_page})


class InventoryParallelTest(unittest.TestCase):
    def test_bound_parallel_reads_use_thread_local_clients_and_preserve_collector_context_and_order(self):
        token = ContextVar("scope")
        lock = Lock()
        workers = 3
        first = Barrier(workers, timeout=3)
        owners = {}
        observed = []
        active = peak = 0

        class Batch:
            def __init__(self, config):
                self.base_client = SimpleNamespace(endpoint="https://batch.example.invalid/service")

            def list_batch_jobs(self, compartment_id, *, retry_strategy):
                nonlocal active, peak
                with lock:
                    active += 1
                    peak = max(peak, active)
                    owners.setdefault(self, set()).add(get_ident())
                    observed.append(token.get())
                try:
                    if compartment_id < workers:
                        first.wait()
                    self_test.assertIsInstance(retry_strategy, oci.retry.NoneRetryStrategy)
                    return page([compartment_id])
                finally:
                    with lock:
                        active -= 1

        self_test = self
        with patch("pilot_parallel.START_INTERVAL", 0), InventoryExecutor(workers) as executor:
            client = executor.client(Batch, {"region": "east"})
            reset = token.set("visible scope")
            try:
                def read(compartment):
                    return executor.pages(client.list_batch_jobs, compartment)
                self.assertEqual(executor.map(read, range(10), label="list_batch_jobs"), [[i] for i in range(10)])
            finally:
                token.reset(reset)
            self.assertEqual(peak, workers)
            self.assertEqual(len(owners), workers)
            self.assertTrue(all(len(threads) == 1 for threads in owners.values()))
            self.assertEqual(observed, ["visible scope"] * 10)

    def test_retry_after_applies_to_the_failed_page_and_gate_is_shared_by_endpoint(self):
        starts = []
        clock = [0.0]

        class Service:
            def __init__(self, config):
                self.base_client = SimpleNamespace(endpoint="https://batch.example.invalid")

            def list_rows(self, **kwargs):
                self_test.assertIsInstance(kwargs.pop("retry_strategy"), oci.retry.NoneRetryStrategy)
                starts.append((clock[0], kwargs.copy()))
                if len(starts) == 1:
                    return page([1], "next")
                if len(starts) == 2:
                    raise oci.exceptions.ServiceError(429, "TooManyRequests", {"Retry-After": "7"}, "private")
                return page([2])

        self_test = self
        notice = []
        with InventoryExecutor(4, progress=notice.append) as executor:
            gate = executor.gate("batch.example.invalid")
            gate.clock = lambda: clock[0]
            gate.wait = lambda delay: clock.__setitem__(0, clock[0] + delay)
            config = {"region": "east"}
            client = executor.client(Service, config)
            self.assertEqual(executor.pages(client.list_rows, compartment_id="a"), [1, 2])
            self.assertEqual([kw for _, kw in starts], [{"compartment_id": "a"},
                             {"compartment_id": "a", "page": "next"}, {"compartment_id": "a", "page": "next"}])
            self.assertGreaterEqual(starts[2][0] - starts[1][0], 7)
            self.assertEqual(gate.capacity, 1)
            self.assertTrue(any("HTTP 429" in m and "inventory" in m for m in notice))
            self.assertFalse(any("private" in m for m in notice))

    def test_suspended_endpoint_stops_work_across_client_classes_and_leaves_other_endpoint_available(self):
        requests = []

        class Service:
            endpoint = "https://service.example.invalid/a"

            def __init__(self, config):
                self.base_client = SimpleNamespace(endpoint=self.endpoint)

            def get_value(self, *, retry_strategy):
                requests.append(self.endpoint)
                if len(requests) == 1:
                    raise oci.exceptions.ServiceError(429, "TooManyRequests", {"Retry-After": "70"}, "private")
                return "ok"

        class SameService(Service):
            endpoint = "https://service.example.invalid/b"

        class OtherService(Service):
            endpoint = "https://other.example.invalid"

        with InventoryExecutor(2) as executor:
            config = {}
            with self.assertRaises(oci.exceptions.ServiceError):
                executor.client(Service, config).get_value()
            with self.assertRaises(InventoryThrottled):
                executor.client(SameService, config).get_value()
            self.assertEqual(executor.client(OtherService, config).get_value(), "ok")
            self.assertEqual(requests, [Service.endpoint, OtherService.endpoint])

    def test_parallel_nested_map_does_not_consume_another_worker(self):
        with InventoryExecutor(2) as executor:
            def outer(i):
                return executor.map(lambda j: (i, j), [3, 4])

            self.assertEqual(executor.map(outer, [1, 2]), [[(1, 3), (1, 4)], [(2, 3), (2, 4)]])

    def test_invalid_page_is_a_failed_read(self):
        repeat = lambda **kwargs: page([], "same")
        missing = lambda **kwargs: SimpleNamespace(data=SimpleNamespace(), headers={})
        with self.assertRaisesRegex(ValueError, "repeated"):
            InventoryExecutor.pages(repeat)
        with self.assertRaisesRegex(ValueError, "Missing items"):
            InventoryExecutor.pages(missing)

    def test_cancellation_wakes_inventory_workers_in_backoff(self):
        paused = Event()

        class Service:
            def __init__(self, config):
                self.base_client = SimpleNamespace(endpoint="https://batch.example.invalid")

            def list_rows(self, **kwargs):
                raise oci.exceptions.ServiceError(429, "TooManyRequests", {"Retry-After": "45"}, "private")

        with InventoryExecutor(2, progress=lambda msg: paused.set()) as executor:
            client = executor.client(Service, {})
            with ThreadPoolExecutor(max_workers=1) as caller:
                result = caller.submit(client.list_rows)
                try:
                    self.assertTrue(paused.wait(2))
                finally:
                    executor.cancel()
                with self.assertRaises(CancelledError):
                    result.result(timeout=2)


if __name__ == "__main__":
    unittest.main()
