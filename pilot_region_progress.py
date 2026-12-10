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
        self.pending = []
        self.buffered_stage = ""
        self.last_report = None
        self.next_heartbeat = None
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
            now = self.owner.clock()
            if self.started is None:
                self.started = now
            background = self.index != self.owner.foreground
            if background:
                self.buffer_heartbeats(now)
            self.latest = message if message.startswith(self.label) else f"{self.label} — {message}"
            if background:
                if not detail:
                    self.pending.append(self.latest)
                    self.buffered_stage = self.latest
                    self.last_report = now
                    self.next_heartbeat = now + self.owner.heartbeat_seconds
            elif not detail:
                self.owner.report(self.latest)
            elif callable(getattr(self.owner.report, "detail", None)):
                self.owner.report.detail(self.latest)

    def buffer_heartbeats(self, now):
        # A background region has no terminal heartbeat thread. Use the stage that
        # was current at each tick, before a new detail, report, or completion arrives.
        while self.next_heartbeat is not None and self.next_heartbeat <= now:
            elapsed = round(self.next_heartbeat - self.last_report)
            self.pending.append(f"Still working ({elapsed}s since last update) — {self.latest}")
            self.buffered_stage = self.latest
            self.next_heartbeat += self.owner.heartbeat_seconds

    def replay(self):
        if not self.completion:
            self.buffer_heartbeats(self.owner.clock())
        for line in self.pending:
            self.owner.report(line)
        self.pending.clear()
        if not self.completion:
            if not self.latest:
                self.owner.report(f"{self.label} — waiting to start")
                return
            if self.latest != self.buffered_stage:
                self.owner.report(self.latest)
            resume = getattr(self.owner.report, "resume", None)
            if self.last_report is not None and callable(resume):
                resume(self.latest, self.last_report)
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
            now = self.owner.clock()
            if self.index != self.owner.foreground:
                self.buffer_heartbeats(now)
            duration = "" if self.started is None else f" in {now - self.started:.1f}s"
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
    """Replay each region's terminal output before handing it the live display."""

    def __init__(self, report, regions, *, clock=time.monotonic, heartbeat_seconds=30):
        self.report = report
        self.clock = clock
        if heartbeat_seconds <= 0:
            raise ValueError("heartbeat_seconds must be positive")
        self.heartbeat_seconds = heartbeat_seconds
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
            self.report(self.regions[self.foreground].completion)
            self.foreground += 1
            if self.foreground == len(self.regions):
                break
            region = self.regions[self.foreground]
            region.replay()
            if not region.completion:
                break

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
