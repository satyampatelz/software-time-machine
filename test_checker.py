"""Tests for the invariant checker: python3 -m unittest test_checker -v"""

import unittest

from checker import InvariantBroken, check
from payment import PaymentSystem


class CheckerTests(unittest.TestCase):
    def test_healthy_system_passes(self) -> None:
        check(PaymentSystem({"ram": 700, "asha": 300}), 1000)

    def test_negative_balance_names_the_rule(self) -> None:
        with self.assertRaises(InvariantBroken) as ctx:
            check(PaymentSystem({"ram": -1, "asha": 1001}), 1000)
        self.assertEqual(ctx.exception.rule, "balance-never-negative")

    def test_non_integer_balance_and_bad_starting_total(self) -> None:
        with self.assertRaises(InvariantBroken) as ctx:
            check(PaymentSystem({"ram": 999.5, "asha": 0}), 1000)
        self.assertEqual(ctx.exception.rule, "balance-is-integer")
        for bad in (-1, 10.5, True):
            with self.assertRaises(ValueError):
                check(PaymentSystem({"ram": 1000}), bad)


if __name__ == "__main__":
    unittest.main()
