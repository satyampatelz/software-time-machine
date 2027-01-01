"""A tiny payment system with one classic hidden bug.

Buggy mode: a payment first *checks* the balance and only later *debits*
it. If two payments check before either debits, both pass and the account
goes negative -- money is created out of nothing.

Fixed mode: check-and-debit happen as one atomic step, and every payment
carries an idempotency key so a duplicated message cannot settle twice.
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class PaymentSystem:
    balances: dict[str, int]
    fixed: bool = False
    settled: set[str] = field(default_factory=set)
    _approved: dict[str, tuple[str, str, int]] = field(default_factory=dict)

    def total_money(self) -> int:
        return sum(self.balances.values())

    def authorize(self, payment_id: str, sender: str, receiver: str, amount: int) -> str:
        # Money is integer units here: a float (10.5) or bool (True == 1)
        # must not silently settle as a fractional / one-unit payment.
        if not isinstance(amount, int) or isinstance(amount, bool):
            return f"rejected (amount must be an integer, got {amount!r})"
        if amount <= 0:
            return f"rejected (amount must be positive, got {amount})"
        if sender not in self.balances or receiver not in self.balances:
            return f"rejected (unknown account {sender!r}->{receiver!r})"
        if sender == receiver:
            return "rejected (self-payment is not allowed)"
        if self.fixed:
            return self._settle_atomic(payment_id, sender, receiver, amount)
        if self.balances[sender] >= amount:
            self._approved[payment_id] = (sender, receiver, amount)
            return f"approved (saw balance {self.balances[sender]})"
        return f"rejected (balance {self.balances[sender]} < {amount})"

    def settle(self, payment_id: str) -> str:
        if self.fixed:
            return "already settled atomically"
        if payment_id in self.settled:
            return "duplicate settle message received"
        if payment_id not in self._approved:
            return "nothing to settle"
        sender, receiver, amount = self._approved.pop(payment_id)
        self.balances[sender] -= amount
        self.balances[receiver] += amount
        self.settled.add(payment_id)
        return f"debited {amount} from {sender}, balance now {self.balances[sender]}"

    def _settle_atomic(self, payment_id: str, sender: str, receiver: str, amount: int) -> str:
        if payment_id in self.settled:
            return "duplicate ignored (idempotency key)"
        if self.balances[sender] < amount:
            return f"rejected (balance {self.balances[sender]} < {amount})"
        self.balances[sender] -= amount
        self.balances[receiver] += amount
        self.settled.add(payment_id)
        return f"paid {amount} to {receiver}, balance now {self.balances[sender]}"
