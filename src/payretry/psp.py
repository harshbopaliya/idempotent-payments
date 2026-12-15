"""A fake payment service provider (card processor) with the failure modes that cause double charges.

Like real PSPs (Stripe, Adyen), it honours an idempotency key: the same key never creates a second
charge. Faults are injected per call:

  network_error  the request never reached the PSP            → no charge, safe to retry
  timeout        the PSP charged the card, the response was lost → the dangerous one
  server_error   503 before charging                          → no charge
  decline        card declined                                → final, don't retry
"""

from __future__ import annotations

import random
import threading
import uuid
from dataclasses import dataclass, field


class PspError(Exception):
    def __init__(self, kind: str):
        super().__init__(kind)
        self.kind = kind  # network_error | timeout | server_error


@dataclass
class Charge:
    id: str
    idempotency_key: str | None
    amount: int
    currency: str
    status: str  # succeeded | declined
    card: str = ""


@dataclass
class FakePSP:
    fault_rate: float = 0.0  # probability of a random fault on each call
    decline_cards: set[str] = field(default_factory=lambda: {"4000000000000002"})
    seed: int = 0
    script: list[str] = field(default_factory=list)  # forced outcomes for the next calls, e.g. ["timeout"]
    honour_idempotency: bool = True

    def __post_init__(self) -> None:
        self.charges: list[Charge] = []
        self.by_key: dict[str, Charge] = {}
        self.calls = 0
        self._lock = threading.Lock()
        self._rng = random.Random(self.seed)

    def _fault(self) -> str | None:
        if self.script:
            f = self.script.pop(0)
            return None if f == "ok" else f
        if self._rng.random() < self.fault_rate:
            return self._rng.choice(["network_error", "timeout", "server_error"])
        return None

    def charge(self, amount: int, currency: str, card: str, idempotency_key: str | None = None) -> Charge:
        with self._lock:
            self.calls += 1
            fault = self._fault()
            if fault in ("network_error", "server_error"):
                raise PspError(fault)
            if self.honour_idempotency and idempotency_key and idempotency_key in self.by_key:
                existing = self.by_key[idempotency_key]
            else:
                existing = None
            if existing is None:
                status = "declined" if card in self.decline_cards else "succeeded"
                existing = Charge("ch_" + uuid.uuid4().hex[:12], idempotency_key, amount, currency, status, card)
                self.charges.append(existing)
                if idempotency_key:
                    self.by_key[idempotency_key] = existing
            if fault == "timeout":
                raise PspError("timeout")  # charged, but the caller never hears about it
            return existing

    def find(self, idempotency_key: str) -> Charge | None:
        """Reconciliation lookup (like listing charges by metadata)."""
        with self._lock:
            return self.by_key.get(idempotency_key)

    # accounting helpers for tests
    def money_captured(self) -> int:
        return sum(c.amount for c in self.charges if c.status == "succeeded")
