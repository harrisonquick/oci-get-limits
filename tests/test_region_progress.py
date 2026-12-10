import threading
import unittest
from unittest.mock import Mock

from pilot_region_progress import RegionProgress


class RegionProgressTests(unittest.TestCase):
    def test_promotion_replays_progress_then_continues_live(self):
        sink = Mock()
        display = RegionProgress(sink, ["east", "west", "north"])
        east, west, north = [display.for_region(i, name) for i, name in enumerate(["east", "west", "north"])]
        east("discovering")
        west("discovering")
        west.detail("1/15 availability reads")
        west("HTTP 429; pausing")
        west("inventory")
        west.detail("7/15 availability reads")
        north("already scanning")
        north.complete([{"status": "unavailable"}])
        east.detail("10/10 availability reads")
        self.assertEqual(["Region 1/3 (east) — discovering"], [call.args[0] for call in sink.call_args_list])
        sink.detail.assert_called_once_with("Region 1/3 (east) — 10/10 availability reads")

        east.complete([{"status": "measured"}, {"status": "error"}])
        west("current foreground step")
        west.complete([])
        lines = [call.args[0] for call in sink.call_args_list]
        self.assertEqual([1, 1, 2, 2, 2, 2, 2, 2, 3, 3], [int(line[7]) for line in lines])
        self.assertIn("1 measured, 1 error", lines[1])
        self.assertEqual([f"Region 2/3 (west) — {message}" for message in (
            "discovering", "HTTP 429; pausing", "inventory", "7/15 availability reads",
            "current foreground step")], lines[2:7])
        self.assertIn(" — complete", lines[7])
        self.assertEqual("Region 3/3 (north) — already scanning", lines[8])
        self.assertIn("1 unavailable", lines[-1])

    def test_replay_does_not_duplicate_the_latest_progress_line(self):
        lines = []
        display = RegionProgress(lines.append, ["east", "west"])
        east, west = display.for_region(0, "east"), display.for_region(1, "west")
        west("inventory")
        west.detail("inventory")
        east.complete([])
        self.assertEqual(lines[1:], ["Region 2/2 (west) — inventory"])
        west("new live step")
        self.assertEqual(lines[-1], "Region 2/2 (west) — new live step")

    def test_live_progress_arriving_during_replay_follows_the_buffered_lines(self):
        lines = []
        replay_started = threading.Event()
        writer_ready = threading.Event()

        def report(line):
            lines.append(line)
            if line.endswith(" — first buffered step"):
                replay_started.set()
                self.assertTrue(writer_ready.wait(5))

        display = RegionProgress(report, ["east", "west"])
        east, west = display.for_region(0, "east"), display.for_region(1, "west")
        west("first buffered step")
        west("second buffered step")

        def write_live():
            if replay_started.wait(5):
                writer_ready.set()
                west("first live step")

        worker = threading.Thread(target=write_live)
        worker.start()
        try:
            east.complete([])
        finally:
            worker.join(timeout=5)
        self.assertFalse(worker.is_alive())
        self.assertEqual(lines[1:], [f"Region 2/2 (west) — {step}" for step in
                                    ("first buffered step", "second buffered step", "first live step")])

    def test_completed_region_replays_heartbeats_with_the_detail_known_at_each_tick(self):
        lines = []
        now = [0]
        display = RegionProgress(lines.append, ["east", "west"], clock=lambda: now[0], heartbeat_seconds=10)
        east, west = display.for_region(0, "east"), display.for_region(1, "west")
        west("inventory")
        now[0] = 6
        west.detail("3 of 20")
        now[0] = 16
        west.detail("12 of 20")
        now[0] = 22
        west("inventory finished")
        now[0] = 24
        west.complete([])
        now[0] = 66
        self.assertEqual(lines, [])
        east.complete([])
        self.assertEqual(lines[1:-1], [
            "Region 2/2 (west) — inventory",
            "Still working (10s since last update) — Region 2/2 (west) — 3 of 20",
            "Still working (20s since last update) — Region 2/2 (west) — 12 of 20",
            "Region 2/2 (west) — inventory finished",
        ])
        self.assertIn("Region 2/2 (west) — complete", lines[-1])

    def test_counters_include_background_responses_before_focus(self):
        now = [100]
        sink = Mock()
        display = RegionProgress(sink, ["east", "west"], clock=lambda: now[0])
        east, west = display.for_region(0, "east"), display.for_region(1, "west")
        now[0] = 101
        east("reading")
        west("reading")
        now[0] = 104
        west.record_429()
        west("HTTP 429; pausing")
        west.detail("HTTP 429; pausing")
        now[0] = 106
        west.record_429()
        east.record_429()
        west.complete([])
        east.complete([])
        lines = [call.args[0] for call in sink.call_args_list]
        self.assertIn("2 managed HTTP 429s (first 3.0s into this region)", lines[-1])
        self.assertEqual("Regional scan finished in 6.0s. Observed 3 HTTP 429s on managed availability and inventory reads "
                         "(first after 4.0s in west).", display.summary())
        self.assertIn("Regional scan interrupted after 6.0s. Observed 3 HTTP 429s", display.summary(interrupted=True))

    def test_promoted_region_keeps_elapsed_time_for_its_next_live_heartbeat(self):
        sink = Mock()
        now = [10]
        display = RegionProgress(sink, ["east", "west"], clock=lambda: now[0])
        west = display.for_region(1, "west")
        west("inventory")
        now[0] = 55
        west.detail("3 of 10")
        now[0] = 80
        display.for_region(0, "east").complete([])
        sink.resume.assert_called_once_with("Region 2/2 (west) — 3 of 10", 10)

    def test_concurrent_completions_stay_in_configured_order(self):
        names = ["r1", "r2", "r3", "r4"]
        lines = []
        display = RegionProgress(lines.append, names)
        done = threading.Barrier(len(names))

        def scan(index, name):
            handle = display.for_region(index, name)
            handle(f"{handle.label} — running")
            done.wait(timeout=5)
            handle.complete([])

        threads = [threading.Thread(target=scan, args=(i, name)) for i, name in enumerate(names)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=5)
        self.assertTrue(all(not thread.is_alive() for thread in threads))
        self.assertEqual([1, 2, 3, 4], [int(line[7]) for line in lines if " — complete" in line])
        self.assertEqual(sorted(int(line[7]) for line in lines), [int(line[7]) for line in lines])
        self.assertEqual([f"Region {i}/4 ({name}) — running" for i, name in enumerate(names, 1)],
                         [line for line in lines if line.endswith(" — running")])
        self.assertIn("0 HTTP 429s", display.summary())


if __name__ == "__main__":
    unittest.main()
