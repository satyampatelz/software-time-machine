"""Invariant checker: the rules that must NEVER break.

An invariant is a promise the system makes, for example "no balance is
ever negative" and "money is never created or destroyed". The time
machine checks every promise after every single event.
"""

from __future__ import annotations

from payment import PaymentSystem


class InvariantBroken(Exception):
    def __init__(self, rule: str, detail: str) -> None:
        super().__init__(f"{rule}: {detail}")
        self.rule = rule
        self.detail = detail


def check(system: PaymentSystem, starting_total: int) -> None:
    for name, balance in system.balances.items():
        if balance < 0:
            raise InvariantBroken(
                "balance-never-negative",
                f"{name} balance is {balance}",
            )
    if system.total_money() != starting_total:
        raise InvariantBroken(
            "money-conserved",
            f"total is {system.total_money()}, started at {starting_total}",
        )
