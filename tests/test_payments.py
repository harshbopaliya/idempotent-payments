import random
import threading

import pytest
from fastapi.testclient import TestClient

from payretry.api import create_app
from payretry.psp import FakePSP
from payretry.service import NaivePaymentService, PaymentService

BODY = {"amount": 4999, "currency": "usd", "card": "4242424242424242"}


class Clock:
    def __init__(self):
        self.t = 1_700_000_000.0

    def __call__(self):
        return self.t


@pytest.fixture
def make(tmp_path):
    def _make(psp=None, **kw):
        psp = psp or FakePSP()
        return PaymentService(str(tmp_path / "p.db"), psp, **kw), psp

    return _make


def test_retry_with_same_key_replays_the_response(make):
    svc, psp = make()
    a = svc.create_payment("m1", "key-1", BODY)
    b = svc.create_payment("m1", "key-1", BODY)
    assert a.status_code == b.status_code == 201 and a.body == b.body and b.replayed
    assert len(psp.charges) == 1


def test_same_key_different_body_is_rejected(make):
    svc, psp = make()
    svc.create_payment("m1", "key-1", BODY)
    r = svc.create_payment("m1", "key-1", {**BODY, "amount": 1})
    assert r.status_code == 422 and len(psp.charges) == 1


def test_lost_response_after_charge_is_retried_safely(make):
    svc, psp = make(FakePSP(script=["timeout"]))  # PSP charges, the response is lost
    r = svc.create_payment("m1", "k", BODY)
    assert r.status_code == 201 and len(psp.charges) == 1 and psp.calls == 2  # retried, PSP deduplicated


def test_unknown_outcome_is_reconciled(make):
    svc, psp = make(FakePSP(script=["timeout", "timeout", "timeout"]))
    r = svc.create_payment("m1", "k", BODY)
    assert r.status_code == 202 and r.body["status"] == "unknown"  # never claims "failed" after a timeout
    assert svc.reconcile() == 1
    again = svc.create_payment("m1", "k", BODY)  # the client's retry now sees the settled result
    assert again.status_code == 201 and again.body["id"] == r.body["id"] and len(psp.charges) == 1


def test_psp_never_reached_fails_cleanly_and_can_be_retried(make):
    svc, psp = make(FakePSP(script=["network_error"] * 3))
    r = svc.create_payment("m1", "k", BODY)
    assert r.status_code == 502 and psp.charges == []
    ok = svc.create_payment("m1", "k", BODY)  # same key: not frozen as a failure
    assert ok.status_code == 201 and ok.body["id"] == r.body["id"] and len(psp.charges) == 1


def test_decline_is_final(make):
    svc, psp = make()
    card = {**BODY, "card": "4000000000000002"}
    r = svc.create_payment("m1", "k", card)
    assert r.status_code == 402
    assert svc.create_payment("m1", "k", card).replayed and psp.calls == 1


def test_concurrent_duplicates_charge_once(make):
    svc, psp = make(FakePSP())
    results, barrier = [], threading.Barrier(16)

    def go():
        barrier.wait()
        results.append(svc.create_payment("m1", "same-key", BODY))

    threads = [threading.Thread(target=go) for _ in range(16)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    codes = sorted(r.status_code for r in results)
    assert len(psp.charges) == 1
    assert set(codes) <= {201, 409} and codes.count(201) >= 1
    ids = {r.body["id"] for r in results if r.status_code == 201}
    assert len(ids) == 1
    assert all(r.retry_after_s for r in results if r.status_code == 409)


class Crash(Exception):
    pass


@pytest.mark.parametrize("point", ["after_payment_created", "after_charge"])
def test_crashed_handler_is_taken_over_after_the_lease(make, point):
    clock, crashed = Clock(), {"done": False}

    def hook(p):
        if p == point and not crashed["done"]:
            crashed["done"] = True
            raise Crash(p)

    svc, psp = make(clock=clock, crash_hook=hook, lease_s=30)
    with pytest.raises(Crash):
        svc.create_payment("m1", "k", BODY)
    assert svc.create_payment("m1", "k", BODY).status_code == 409  # lease still held by the "dead" handler
    clock.t += 31
    r = svc.create_payment("m1", "k", BODY)
    assert r.status_code == 201 and len(psp.charges) == 1  # after_charge: PSP returned the original charge


def test_fencing_stops_a_stale_handler_from_overwriting(make):
    clock, inner = Clock(), {}

    def hook(p):
        if p == "after_charge" and not inner:
            inner["takeover"] = None  # set before the nested call so the retry doesn't stall too
            clock.t += 31  # the first handler stalls past its lease…
            inner["takeover"] = svc.create_payment("m1", "k", BODY)  # …and a retry takes the key over

    svc, psp = make(clock=clock, crash_hook=hook, lease_s=30)
    stale = svc.create_payment("m1", "k", BODY)
    row = svc._conn().execute("SELECT fence, state, response_body FROM idempotency_keys").fetchone()
    assert row["fence"] == 2 and row["state"] == "completed"
    assert inner["takeover"].status_code == stale.status_code == 201
    assert inner["takeover"].body == stale.body and len(psp.charges) == 1


def test_merchants_are_isolated(make):
    svc, psp = make()
    a = svc.create_payment("m1", "k", BODY)
    b = svc.create_payment("m2", "k", BODY)  # same key, different merchant: a different payment
    assert a.body["id"] != b.body["id"] and len(psp.charges) == 2
    assert svc.get_payment("m2", a.body["id"]).status_code == 404


@pytest.mark.parametrize("body", [{}, {"amount": -5, "card": "4242424242424242"}, {"amount": "10", "card": "4242424242424242"}])
def test_validation(make, body):
    svc, _ = make()
    assert svc.create_payment("m1", "k", body).status_code == 400
    assert svc.create_payment("m1", "", BODY).status_code == 400


def test_chaos_no_double_charges(tmp_path):
    n = 150

    psp = FakePSP(fault_rate=0.35, seed=3)
    svc = PaymentService(str(tmp_path / "chaos.db"), psp)
    naive_psp = FakePSP(fault_rate=0.35, seed=3)
    naive = NaivePaymentService(naive_psp)
    rng = random.Random(3)
    bodies = [{**BODY, "amount": rng.randint(100, 10_000), "card": f"42424242{i:08d}"} for i in range(n)]
    for svc_, _p in ((svc, psp), (naive, naive_psp)):
        for i, body in enumerate(bodies):
            for _ in range(5):
                r = svc_.create_payment("m1", f"order-{i}", body)
                if r.status_code in (201, 402):
                    break
    svc.reconcile()

    def charges_per_customer(p):
        counts = {}
        for c in p.charges:
            counts[c.card] = counts.get(c.card, 0) + 1
        return counts

    ours_counts, naive_counts = charges_per_customer(psp), charges_per_customer(naive_psp)
    assert max(ours_counts.values()) == 1  # nobody charged twice
    db = svc._conn()
    assert db.execute("SELECT count(*) FROM payments").fetchone()[0] == n  # one payment per order
    assert db.execute("SELECT count(*) FROM payments WHERE status = 'succeeded'").fetchone()[0] == len(psp.charges)
    assert db.execute("SELECT count(*) FROM payments WHERE status IN ('unknown', 'processing')").fetchone()[0] == 0
    # the naive service turns lost responses into second charges
    assert sum(v - 1 for v in naive_counts.values()) > 0


def test_http_api(tmp_path):
    app = create_app(PaymentService(str(tmp_path / "api.db"), FakePSP()))
    c = TestClient(app)
    h = {"idempotency-key": "abc", "x-merchant-id": "m1"}
    a = c.post("/v1/payments", json=BODY, headers=h)
    b = c.post("/v1/payments", json=BODY, headers=h)
    assert a.status_code == 201 and b.headers["Idempotent-Replayed"] == "true" and a.json() == b.json()
    assert c.get(f"/v1/payments/{a.json()['id']}", headers={"x-merchant-id": "m1"}).status_code == 200
    assert c.post("/v1/payments", json=BODY, headers={"x-merchant-id": "m1"}).status_code == 400
