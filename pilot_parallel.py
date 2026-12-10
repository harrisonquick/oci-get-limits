"""Bound synchronous, read-only OCI availability requests to one regional endpoint."""

from collections.abc import Mapping
from concurrent.futures import CancelledError, FIRST_COMPLETED, ThreadPoolExecutor, wait as wait_futures
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import math
import random
import re
import threading
import time

import oci


MAX_ATTEMPTS = 3
BASE_BACKOFF = 2.0
MAX_WAIT = 60.0
START_INTERVAL = 0.125
THROTTLED_INTERVAL = 1.0
MIN_PARALLEL_READS = 8


def public_name(value):
    return value if isinstance(value, str) and re.fullmatch(r"[a-z0-9][a-z0-9-]{0,79}", value) else "(name withheld)"


class AvailabilityThrottled(Exception):
    status = 429
    code = "AvailabilityReadsSuspendedInRegion"


def _retry_after(headers):
    if not isinstance(headers, Mapping):
        return None
    value = next((str(v).strip() for k, v in headers.items() if k.lower() == "retry-after"), "")
    if value.isascii() and value.isdigit():
        return float(value)
    try:
        stamp = parsedate_to_datetime(value)
        return max(0, (stamp - datetime.now(timezone.utc)).total_seconds()) if stamp.tzinfo else None
    except (ValueError, TypeError, OverflowError):
        return None


def _transient(exc):
    status = getattr(exc, "status", None)
    return (isinstance(exc, (oci.exceptions.BaseRequestException, ConnectionError, TimeoutError))
            or (isinstance(status, int) and 500 <= status < 600 and status != 501)
            or (status == 409 and getattr(exc, "code", None) in ("IncorrectState", "LockConflict")))


class ReadGate:
    """Pace and retry individual read attempts sharing one OCI endpoint."""

    read_label = "availability reads"
    suspended_label = "native Limits reads"
    scope_label = "in this region"
    suspension_error = AvailabilityThrottled

    def __init__(self, workers, *, progress=None, clock=None, wait=None):
        self.capacity = workers
        self.progress = progress
        self.stage = "OCI Limits"
        self.active = 0
        self.changed = threading.Condition()
        self.clock = clock or time.monotonic
        self.wait = wait or self.changed.wait
        self.next_start = 0.0
        self.throttled = self.halted = self.cancelled = False
        self.no_retry = oci.retry.NoneRetryStrategy()

    def cancel(self):
        with self.changed:
            self.cancelled = True
            self.changed.notify_all()

    def _enter(self, not_before):
        with self.changed:
            while True:
                if self.cancelled:
                    raise CancelledError()
                if self.halted:
                    raise self.suspension_error()
                delay = max(not_before, self.next_start) - self.clock()
                if self.active < self.capacity and delay <= 0:
                    self.active += 1
                    self.next_start = self.clock() + (THROTTLED_INTERVAL if self.throttled else START_INTERVAL)
                    return
                self.wait(delay if delay > 0 else None)

    def call(self, operation, *args, **kwargs):
        not_before = 0.0
        for attempt in range(1, MAX_ATTEMPTS + 1):
            self._enter(not_before)
            try:
                return operation(*args, retry_strategy=self.no_retry, **kwargs)
            except Exception as exc:
                throttled = getattr(exc, "status", None) == 429
                if throttled:
                    record = getattr(self.progress, "record_429", None)
                    if callable(record):
                        record()
                if not throttled and (attempt == MAX_ATTEMPTS or not _transient(exc)):
                    raise
                base = BASE_BACKOFF * 2 ** (attempt - 1)
                delay = base + random.uniform(0, base / 4)
                if throttled:
                    delay = max(delay, _retry_after(getattr(exc, "headers", None)) or 0)
                not_before = self.clock() + delay
                if throttled:
                    with self.changed:
                        first = not self.throttled
                        self.capacity, self.throttled = 1, True
                        self.next_start = max(self.next_start, not_before)
                        self.halted = self.halted or delay > MAX_WAIT or attempt == MAX_ATTEMPTS
                        if self.progress and (first or self.halted):
                            if self.halted:
                                self.progress(f"{self.stage} — HTTP 429; suspending remaining {self.suspended_label} {self.scope_label}")
                            else:
                                self.progress(f"{self.stage} — HTTP 429; pausing {self.read_label} for at least "
                                              f"{math.ceil(delay)}s and continuing with one worker {self.scope_label}")
                        if self.halted:
                            raise
            finally:
                with self.changed:
                    self.active -= 1
                    self.changed.notify_all()


class NativeReader(ReadGate):
    """One regional Limits gate with a separate SDK client in each worker."""

    def __init__(self, make_client, workers, **options):
        super().__init__(workers, **options)
        self.make_client = make_client
        self.clients = threading.local()

    def get_resource_availability(self, service, name, compartment, **scope):
        def read(**kwargs):
            if not hasattr(self.clients, "client"):
                self.clients.client = self.make_client()
            return self.clients.client.get_resource_availability(service, name, compartment, **kwargs)

        return self.call(read, **scope)


def prefetch(keys, reader, progress, stage):
    """Run at most a worker-sized window; consume results later in original catalog order."""
    keys = dict.fromkeys(keys)
    total, workers = len(keys), reader.capacity
    if total < MIN_PARALLEL_READS or workers < 2:
        return {}
    results, futures = {}, {}
    source = iter(keys)
    executor = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="limits-read")
    last_notice = 0.0
    failed = skipped = 0

    def read(key):
        service, name, compartment, domain, subscription = key
        args = {}
        if domain:
            args["availability_domain"] = domain
        if subscription:
            args["subscription_id"] = subscription
        return reader.get_resource_availability(service, name, compartment, **args)

    def update(force=False):
        nonlocal last_notice
        if progress:
            active = next((key for f, key in futures.items() if f.running()), None)
            sample = f", e.g. {public_name(active[1])}" if active else ""
            counts = f" ({failed} failed, {skipped} skipped)" if failed or skipped else ""
            message = (f"{stage} — {len(results) - skipped}/{total} availability reads completed{counts}; "
                       f"{len(futures)} in flight{sample} (including pacing or retry waits)")
            now = time.monotonic()
            if force or now - last_notice >= 15:
                progress(message)
                last_notice = now
            elif callable(getattr(progress, "detail", None)):
                progress.detail(message)

    try:
        while len(results) < total:
            while len(futures) < reader.capacity:
                if reader.cancelled:
                    raise CancelledError()
                key = next(source, None)
                if key is None:
                    break
                if reader.halted:
                    results[key] = AvailabilityThrottled()
                    skipped += 1
                else:
                    futures[executor.submit(read, key)] = key
            if futures:
                update()
                done, _ = wait_futures(futures, timeout=1, return_when=FIRST_COMPLETED)
                for future in done:
                    key = futures.pop(future)
                    try:
                        results[key] = future.result()
                    except CancelledError:
                        raise
                    except Exception as exc:
                        results[key] = exc
                        if isinstance(exc, AvailabilityThrottled):
                            skipped += 1
                        else:
                            failed += 1
        update(force=True)
    except BaseException:
        reader.cancel()
        executor.shutdown(wait=False, cancel_futures=True)
        raise
    executor.shutdown(wait=True)
    return results
