import threading
import unittest
from unittest.mock import Mock

from pilot_region_progress import RegionProgress


class RegionProgressTests(unittest.TestCase):
    def test_only_the_foreground_is_live_and_promotion_shows_current_detail(self):
        sink = Mock()
        display = RegionProgress(sink, ["east", "west", "north"])
        east, west, north = [display.for_region(i, name) for i, name in enumerate(["east", "west", "north"])]
        east("discovering")
        west("old stage")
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
        self.assertEqual([1, 1, 2, 2, 2, 3], [int(line[7]) for line in lines])
        self.assertIn("1 measured, 1 error", lines[1])
        self.assertEqual("Region 2/3 (west) — 7/15 availability reads", lines[2])
        self.assertIn("1 unavailable", lines[-1])
        self.assertNotIn("old stage", "\n".join(lines))
        self.assertNotIn("already scanning", "\n".join(lines))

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
        self.assertIn("0 HTTP 429s", display.summary())


if __name__ == "__main__":
    unittest.main()
