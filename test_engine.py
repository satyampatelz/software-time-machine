"""Tests for the deterministic engine: python3 -m unittest test_engine -v"""

import unittest

from engine import Engine, derive_seed


class EngineTests(unittest.TestCase):
    def test_negative_or_non_integer_times_are_rejected(self) -> None:
        engine = Engine(0)
        for bad in (-1, 1.5, True):
            with self.assertRaises(ValueError):
                engine.schedule(bad, "x", lambda: "x")
            with self.assertRaises(ValueError):
                engine.after(bad, "x", lambda: "x")
            with self.assertRaises(ValueError):
                engine.run(until=bad)

    def test_until_stops_before_later_events_and_can_resume(self) -> None:
        engine = Engine(3)
        engine.schedule(10, "early", lambda: "a")
        engine.schedule(20, "late", lambda: "b")
        engine.run(until=10)
        self.assertEqual(engine.now, 10)
        self.assertEqual(engine.stats["events"], 1)
        engine.run()
        self.assertEqual(engine.now, 20)
        self.assertEqual(engine.stats["events"], 2)

    def test_labelled_rng_streams_are_independent(self) -> None:
        # Drawing from one stream must not shift another stream: this is
        # what makes removing a payment unable to change other fates.
        engine = Engine(9)
        first = [engine.rng_for("a").random() for _ in range(3)]
        other = Engine(9)
        other.rng_for("b").random()
        self.assertEqual(first, [other.rng_for("a").random()
                                 for _ in range(3)])

    def test_derive_seed_is_stable_and_label_sensitive(self) -> None:
        self.assertEqual(derive_seed(7, "pay-1"), derive_seed(7, "pay-1"))
        self.assertNotEqual(derive_seed(7, "pay-1"), derive_seed(7, "pay-2"))
        self.assertNotEqual(derive_seed(7, "pay-1"), derive_seed(8, "pay-1"))


if __name__ == "__main__":
    unittest.main()
