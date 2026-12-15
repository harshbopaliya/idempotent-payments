"""150 customers pay once each over a flaky PSP (35% faults); clients retry up to 5x with the same key."""

import random
import sys
import tempfile
from collections import Counter

from payretry.psp import FakePSP
from payretry.service import NaivePaymentService, PaymentService


def run(kind: str, n: int = 150, fault_rate: float = 0.35, seed: int = 3) -> dict:
    psp = FakePSP(fault_rate=fault_rate, seed=seed)
    svc = PaymentService(tempfile.mktemp(suffix=".db"), psp) if kind == "idempotent" else NaivePaymentService(psp)
    rng = random.Random(seed)
    for i in range(n):
        body = {"amount": rng.randint(100, 10_000), "currency": "usd", "card": f"42424242{i:08d}"}
        for _ in range(5):
            if svc.create_payment("m1", f"order-{i}", body).status_code in (201, 402):
                break
    if kind == "idempotent":
        svc.reconcile()
    per_customer = Counter(c.card for c in psp.charges)
    return {"customers charged": len(per_customer), "charged twice or more": sum(v > 1 for v in per_customer.values()),
            "extra charges": sum(v - 1 for v in per_customer.values()), "psp calls": psp.calls}


if __name__ == "__main__":
    seeds = [int(s) for s in sys.argv[1:]] or [1, 2, 3]
    print("| service | seed | customers charged | charged twice+ | extra charges | PSP calls |\n|---|---|---|---|---|---|")
    for kind in ("naive", "idempotent"):
        for s in seeds:
            r = run(kind, seed=s)
            print(f"| {kind} | {s} | {r['customers charged']}/150 | {r['charged twice or more']} | {r['extra charges']} | {r['psp calls']} |")
