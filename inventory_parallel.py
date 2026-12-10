"""Execute read-only service inventory with a shared cooldown per regional endpoint."""

from concurrent.futures import CancelledError, FIRST_COMPLETED, ThreadPoolExecutor, wait as wait_futures
from contextvars import copy_context
import re
import threading
import time
from urllib.parse import urlsplit

import oci

from pilot_parallel import ReadGate


class InventoryThrottled(oci.exceptions.ServiceError):
    def __init__(self):
        super().__init__(429, "InventoryReadsSuspended", {}, "Inventory endpoint is cooling down.")


class InventoryGate(ReadGate):
    read_label = suspended_label = "inventory reads"
    scope_label = "for this endpoint"
    suspension_error = InventoryThrottled


class _InventoryClient:
    """Resolve each read on the calling thread's own OCI transport."""

    def __init__(self, owner, client_class, config, options):
        self.owner = owner
        self.client_class = client_class
        self.config = config
        self.options = options
        self.local = threading.local()

    def __getattr__(self, name):
        if not (name.startswith(("list_", "get_")) or name == "summarize_metrics_data"):
            raise AttributeError(name)
        if not hasattr(self.client_class, name):
            raise AttributeError(name)

        def read(*args, **kwargs):
            if not hasattr(self.local, "client"):
                self.local.client = self.client_class(dict(self.config), **self.options)
            client = self.local.client
            # Multiple generated client classes can target the same endpoint. Never emit endpoint URLs.
            endpoint = getattr(getattr(client, "base_client", None), "endpoint", None)
            authority = urlsplit(endpoint).netloc.lower() if isinstance(endpoint, str) else None
            gate = self.owner.gate(authority or self.options.get("service_endpoint") or self.client_class)
            return gate.call(getattr(client, name), *args, **kwargs)

        read.__name__ = name
        return read


class InventoryExecutor:
    """One executor per region. Independent reads overlap; pagination for one list stays ordered."""

    def __init__(self, workers, *, progress=None, stage="Service inventory"):
        if type(workers) is not int or not 1 <= workers <= 8:
            raise ValueError("inventory workers must be an integer from 1 to 8")
        self.workers = workers
        self.progress = progress
        self.stage = stage
        self.pool = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="inventory-read")
        self.local = threading.local()
        self.gates = {}
        self.clients = {}
        self.lock = threading.Lock()
        self.cancelled = False
        self.last_notice = 0.0

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        if exc_type:
            self.cancel()
        self.pool.shutdown(wait=not self.cancelled, cancel_futures=True)

    def cancel(self):
        with self.lock:
            self.cancelled = True
            for gate in self.gates.values():
                gate.cancel()

    def gate(self, endpoint):
        with self.lock:
            if self.cancelled:
                raise CancelledError()
            if endpoint not in self.gates:
                self.gates[endpoint] = InventoryGate(self.workers, progress=self.progress)
            gate = self.gates[endpoint]
            gate.stage = self.stage
            return gate

    def client(self, client_class, config, signer=None, **kwargs):
        # This executor belongs to one regional scanner/identity. Reuse proxies for repeated queue URLs.
        key = (client_class, id(config), id(signer), tuple(sorted(kwargs.items())))
        with self.lock:
            if key not in self.clients:
                if signer is not None:
                    kwargs["signer"] = signer
                self.clients[key] = _InventoryClient(self, client_class, config, kwargs)
            return self.clients[key]

    @staticmethod
    def pages(operation, *args, **kwargs):
        """One retry owner per API page. Preserve the original caller's scope and filters."""
        results = []
        seen = set()
        while True:
            response = operation(*args, **kwargs)
            data = response.data
            items = data if isinstance(data, list) else getattr(data, "items", None)
            if not isinstance(items, list):
                raise ValueError("Missing items in OCI inventory list response")
            results.extend(items)
            token = response.headers.get("opc-next-page")
            if not token:
                return results
            if token in seen:
                raise ValueError("OCI inventory list repeated a pagination token")
            seen.add(token)
            kwargs["page"] = token

    def map(self, function, items, label=None):
        """Bound submitted work, retain input order and propagate the collector's read context."""
        items = list(items)
        if self.cancelled:
            raise CancelledError()
        if len(items) < 2 or self.workers == 1 or getattr(self.local, "in_worker", False):
            return [function(item) for item in items]

        def run(item):
            self.local.in_worker = True
            try:
                return function(item)
            finally:
                self.local.in_worker = False

        pending = {}
        results = [None] * len(items)
        position = 0
        completed = 0
        name = label if isinstance(label, str) and re.fullmatch(r"[a-z][a-z0-9_]{0,79}", label) else "inventory"
        try:
            while completed < len(items):
                while len(pending) < self.workers and position < len(items):
                    future = self.pool.submit(copy_context().run, run, items[position])
                    pending[future] = position
                    position += 1
                if self.progress:
                    message = (f"{self.stage} — {name} {completed}/{len(items)} complete, "
                               f"{len(pending)} in flight (including pacing or retry waits)")
                    now = time.monotonic()
                    if now - self.last_notice >= 15:
                        self.progress(message)
                        self.last_notice = now
                    elif callable(getattr(self.progress, "detail", None)):
                        self.progress.detail(message)
                done, _ = wait_futures(pending, return_when=FIRST_COMPLETED)
                for future in done:
                    results[pending.pop(future)] = future.result()
                    completed += 1
        except Exception:
            for future in pending:
                future.cancel()
            wait_futures(pending)
            raise
        except BaseException:
            self.cancel()
            for future in pending:
                future.cancel()
            raise
        return results
