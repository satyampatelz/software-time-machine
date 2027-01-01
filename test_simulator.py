"""Tests for the tiny simulator: python3 -m unittest test_simulator -v"""

import unittest

from simulator import Simulator


class SimulatorTests(unittest.TestCase):
    def test_negative_or_non_integer_times_are_rejected(self) -> None:
        sim = Simulator(0)
        for bad in (-1, 2.5, True):
            with self.assertRaises(ValueError):
                sim.schedule(bad, "x", lambda: "x")
        self.assertEqual(sim.run(), [])

    def test_events_run_in_virtual_time_order(self) -> None:
        sim = Simulator(1)
        sim.schedule(30, "c", lambda: "third")
        sim.schedule(10, "a", lambda: "first")
        sim.schedule(20, "b", lambda: "second")
        trace = sim.run()
        self.assertEqual([line.split()[-1] for line in trace],
                         ["first", "second", "third"])
        self.assertEqual(sim.now, 30)

    def test_same_seed_same_trace_hash(self) -> None:
        def build() -> Simulator:
            sim = Simulator(42)
            for i in range(10):
                sim.schedule(100, f"event-{i}", lambda i=i: f"ran {i}")
            sim.run()
            return sim

        self.assertEqual(build().trace, build().trace)
        self.assertEqual(build().trace_hash(), build().trace_hash())


if __name__ == "__main__":
    unittest.main()
