"""Display one region at a time while regional scans run concurrently."""

from collections import Counter
import threading
import time

from pilot_parallel import public_name


class _Region:
    def __init__(self, owner, index, name, total):
        self.owner = owner
        self.index = index
        self.name = name
        self.label = f"Region {index + 1}/{total} ({public_name(name)})"
        self.latest = ""
        self.completion = ""
        self.started = None
        self.throttles = 0
        self.first_throttle = None

    def __call__(self, message):
        self._update(message, detail=False)

    def detail(self, message):
        self._update(message, detail=True)

    def _update(self, message, detail):
        with self.owner.lock:
            if self.completion:
                return
            if self.started is None:
                self.started = self.owner.clock()
            self.latest = message if message.startswith(self.label) else f"{self.label} — {message}"
            if self.index == self.owner.foreground:
                if not detail:
                    self.owner.report(self.latest)
                elif callable(getattr(self.owner.report, "detail", None)):
                    self.owner.report.detail(self.latest)

    def record_429(self):
        """Count an actual OCI response, independently of retry and suspension messages."""
        with self.owner.lock:
            self.throttles += 1
            if self.first_throttle is None:
                self.first_throttle = self.owner.clock()

    def complete(self, rows):
        counts = Counter(row.get("status") for row in rows)
        outcomes = ", ".join(f"{counts[key]} {label}" for key, label in (
            ("measured", "measured"), ("partial", "partial"), ("unavailable", "unavailable"),
            ("error", "error" if counts["error"] == 1 else "errors")) if counts[key])
        with self.owner.lock:
            if self.completion:
                return
            duration = "" if self.started is None else f" in {self.owner.clock() - self.started:.1f}s"
            total = sum(counts.values())
            observations = f"{total} {'observation' if total == 1 else 'observations'} collected"
            if outcomes:
                observations += f" ({outcomes})"
            throttle = f"{self.throttles} managed HTTP 429{'s' if self.throttles != 1 else ''}"
            if self.first_throttle is not None and self.started is not None:
                throttle += f" (first {self.first_throttle - self.started:.1f}s into this region)"
            self.completion = f"{self.label} — complete{duration}. {observations}. {throttle}."
            if self.index == self.owner.foreground:
                self.owner.advance()


class RegionProgress:
    """Retain the latest background detail, promoting regions in configured order."""

    def __init__(self, report, regions, *, clock=time.monotonic):
        self.report = report
        self.clock = clock
        self.started = clock()
        self.lock = threading.Lock()
        self.foreground = 0
        self.regions = [_Region(self, i, name, len(regions)) for i, name in enumerate(regions)]

    def for_region(self, index, region):
        handle = self.regions[index]
        if handle.name != region:
            raise ValueError("Region does not match its position in the scan")
        return handle

    def advance(self):
        # The caller holds the lock so a newly promoted worker cannot print ahead of the handoff.
        while self.foreground < len(self.regions):
            region = self.regions[self.foreground]
            if not region.completion:
                self.report(region.latest or f"{region.label} — waiting to start")
                break
            self.report(region.completion)
            self.foreground += 1

    def summary(self, *, interrupted=False):
        with self.lock:
            total = sum(region.throttles for region in self.regions)
            elapsed = self.clock() - self.started
            status = "interrupted after" if interrupted else "finished in"
            message = (f"Regional scan {status} {elapsed:.1f}s. Observed {total} "
                       f"HTTP 429{'s' if total != 1 else ''} on managed availability and inventory reads")
            throttled = [region for region in self.regions if region.first_throttle is not None]
            if throttled:
                first = min(throttled, key=lambda region: region.first_throttle)
                message += f" (first after {first.first_throttle - self.started:.1f}s in {public_name(first.name)})"
            return message + "."
