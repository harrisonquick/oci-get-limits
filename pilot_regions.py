"""Schedule regional collectors and reconcile their observations in configured order."""

from concurrent.futures import CancelledError, ThreadPoolExecutor, as_completed
from contextlib import contextmanager
import threading

import pilot_collect
import pilot_email
import pilot_ocir


class _ScanContext:
    def __init__(self, regions):
        self.regions = regions
        self.stopped = threading.Event()
        self.active = set()
        self.lock = threading.Lock()
        self.children_lock = threading.Lock()
        self.children = None

    def check(self):
        if self.stopped.is_set():
            raise CancelledError()

    def pages(self, operation, *args, **kwargs):
        # OCI's pagination helper can issue multiple page requests and retries.
        def read_page(*args, **kwargs):
            self.check()
            return operation(*args, **kwargs)
        return pilot_collect._all_pages(read_page, *args, **kwargs)

    def compartments(self, discover):
        # Use the first configured IAM region once, even if a background job gets here first.
        with self.children_lock:
            self.check()
            if self.children is None:
                self.children = discover()
            return self.children

    @contextmanager
    def watch(self, *resources):
        resources = [r for r in resources if r is not None]
        with self.lock:
            self.check()
            self.active.update(resources)
        try:
            yield
        finally:
            with self.lock:
                self.active.difference_update(resources)

    def cancel(self):
        with self.lock:
            self.stopped.set()
            active = tuple(self.active)
        for resource in active:
            resource.cancel()


def collect_additional(config, signer, regions, options, native, report, check=None):
    """Read the enabled regional adapters, respecting the same service filters as Limits."""
    services = options.get("services")
    ocir = options.get("ocir", {}).get("enabled", True) and (not services or "ocir" in services)
    email = options.get("email", {}).get("enabled") and (not services or {"email", "email-delivery"}.intersection(services))
    rows = []
    cancel = {"check_cancelled": check} if check else {}
    if ocir:
        if check:
            check()
        report("Reading Container Registry inventory")
        rows.extend(pilot_ocir.collect_ocir(config, signer, regions, options, **cancel))
    if email:
        if check:
            check()
        report("Reading Email Delivery metrics")
        rows.extend(pilot_email.collect_email(config, signer, regions, options, native, **cancel))
    return rows


def collect_regions(config, signer, regions, options, progress, *, on_region=None):
    """Collect each resolved region with its own worker budget. Only return after all jobs succeed."""
    concurrency = options.get("parallel_regions", 1)
    if type(concurrency) is not int or not 1 <= concurrency <= 8:
        raise ValueError("parallel_regions must be an integer from 1 to 8")
    regions = list(dict.fromkeys(regions))
    if not regions:
        return []
    context = _ScanContext(regions)
    serial_state = pilot_collect.LimitReadState()

    def collect(index, region):
        context.check()
        report = progress.for_region(index, region)
        # In serial mode, a confirmed GLOBAL measurement still prevents the next region's read.
        # Concurrent jobs reconcile their independent results in configured order after collection.
        state = serial_state if concurrency == 1 else pilot_collect.LimitReadState()
        native = pilot_collect.collect_limits(config, signer, [region], options, report,
                                              scan_context=context, read_state=state)
        additional = collect_additional(config, signer, [region], options, native, report, check=context.check)
        context.check()
        report.complete(native + additional)
        global_keys = {key for key in state.completed if key[2] == "GLOBAL"}
        state.completed.intersection_update(global_keys)
        return native, additional, state

    results = [None] * len(regions)

    def accept(index, result):
        results[index] = result
        if on_region is not None:
            native, additional, _ = result
            # Later regions can supersede a GLOBAL limit or a regional inventory substitute.
            # Only observations that survive cross-region reconciliation can alert now.
            stable = [row for row in native if row["region"] == regions[index] and not pilot_collect.is_global_substitute(row)]
            stable.extend(row for row in additional if row["region"] == regions[index])
            on_region(regions[index], stable)

    # Keep even a single collector moving while the coordinator delivers notifications.
    if concurrency == 1 and on_region is None:
        for index, region in enumerate(regions):
            accept(index, collect(index, region))
    else:
        pool = ThreadPoolExecutor(max_workers=concurrency, thread_name_prefix="oci-region")
        try:
            futures = {pool.submit(collect, i, region): i for i, region in enumerate(regions)}
            for future in as_completed(futures):
                accept(futures[future], future.result())
        except BaseException:
            context.cancel()
            pool.shutdown(wait=True, cancel_futures=True)
            raise
        pool.shutdown(wait=True)

    native_rows, additional_rows = [], []
    completed_globals, confirmed_globals = set(), set()
    for native, additional, state in results:
        for row in native:
            if concurrency > 1 and (row.get("region") == "GLOBAL" or row.get("native_scope_type") == "GLOBAL"):
                if (row["limit"] == "accessible-compartments" and row["source"] == "IAM.ListCompartments"
                        and state.fallback_triggers and state.fallback_triggers <= completed_globals):
                    continue
                # OCI can return a different quota or child fallback in a later region. The
                # sequential collector has already accepted the first complete GLOBAL reading.
                key = (row["service"], row["limit"], "GLOBAL", row["tenancy"], row["compartment"])
                root = (*key[:-1], row["tenancy"])
                if key in completed_globals or (not options.get("compartments") and root in completed_globals):
                    continue
            native_rows.append(row)
        additional_rows.extend(additional)
        confirmed_globals.update(state.confirmed_global)
        completed_globals.update(state.completed)
    return pilot_collect.merge_observations(native_rows, confirmed_globals) + additional_rows
