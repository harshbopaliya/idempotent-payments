"""Payment service that never charges a customer twice.

Three layers, each covering a different way duplicates happen:

1. Client → us: the `Idempotency-Key` header. The first request with a key inserts a row
   (PRIMARY KEY (merchant_id, key)); every later request with that key either replays the stored
   response, waits (409, the first one is still running), or is rejected (422, same key with a
   different body).
2. Concurrent / crashed handlers: the key row is a *lease* with a fencing token. A handler that
   crashed mid-flight leaves a lease that expires; the next request takes it over and bumps the
   fence. A slow original that wakes up later can't overwrite the result: its writes are
   conditional on the fence it held.
3. Us → PSP: the PSP call carries *our* stable idempotency key (the payment id), so retrying after
   an ambiguous timeout returns the original charge instead of creating a second one. Outcomes
   that stay unknown are parked as `unknown` and settled by the reconciler.

Payment state machine:   processing → succeeded | declined | failed
                         processing → unknown → succeeded | declined | failed   (reconciler)
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from .psp import FakePSP, PspError

SCHEMA = """
CREATE TABLE IF NOT EXISTS idempotency_keys (
  merchant_id TEXT NOT NULL, key TEXT NOT NULL,
  request_hash TEXT NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('in_progress', 'completed')),
  fence INTEGER NOT NULL, locked_until REAL NOT NULL,
  payment_id TEXT, response_code INTEGER, response_body TEXT,
  created_at REAL NOT NULL,
  PRIMARY KEY (merchant_id, key)
);
CREATE TABLE IF NOT EXISTS payments (
  id TEXT PRIMARY KEY, merchant_id TEXT NOT NULL, amount INTEGER NOT NULL CHECK (amount > 0),
  currency TEXT NOT NULL, card_last4 TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('processing', 'succeeded', 'declined', 'failed', 'unknown')),
  psp_charge_id TEXT UNIQUE, attempts INTEGER NOT NULL DEFAULT 0,
  created_at REAL NOT NULL, updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS payment_attempts (
  id INTEGER PRIMARY KEY AUTOINCREMENT, payment_id TEXT NOT NULL REFERENCES payments(id),
  outcome TEXT NOT NULL, detail TEXT, created_at REAL NOT NULL
);
"""

TRANSITIONS = {"processing": {"succeeded", "declined", "failed", "unknown"},
               "unknown": {"succeeded", "declined", "failed"},
               "failed": {"processing"}}  # PSP never reached: a retry with the same key may try again
RETRYABLE = {"network_error", "timeout", "server_error"}


@dataclass
class Response:
    status_code: int
    body: dict[str, Any]
    replayed: bool = False
    retry_after_s: float | None = None


class Conflict(Exception):
    pass


def request_hash(body: dict[str, Any]) -> str:
    return hashlib.sha256(json.dumps(body, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


class PaymentService:
    def __init__(self, db_path: str, psp: FakePSP, *, lease_s: float = 30.0, psp_attempts: int = 3,
                 backoff_s: float = 0.0, clock: Callable[[], float] = time.time,
                 crash_hook: Callable[[str], None] | None = None):
        self.db_path, self.psp = db_path, psp
        self.lease_s, self.psp_attempts, self.backoff_s, self.clock = lease_s, psp_attempts, backoff_s, clock
        self.crash_hook = crash_hook or (lambda point: None)  # tests inject crashes at named points
        self._local = threading.local()
        self._conn().executescript(SCHEMA)

    def _conn(self) -> sqlite3.Connection:
        if not hasattr(self._local, "c"):
            c = sqlite3.connect(self.db_path, timeout=30, isolation_level=None, check_same_thread=False)
            c.execute("PRAGMA journal_mode=WAL")
            c.execute("PRAGMA busy_timeout=30000")
            c.row_factory = sqlite3.Row
            self._local.c = c
        return self._local.c

    def _tx(self):
        conn = self._conn()

        class Tx:
            def __enter__(self_inner):
                conn.execute("BEGIN IMMEDIATE")  # take the write lock up front: no lost updates
                return conn

            def __exit__(self_inner, exc_type, *_):
                conn.execute("ROLLBACK" if exc_type else "COMMIT")

        return Tx()

    # ---- public API ---------------------------------------------------------------------------
    def create_payment(self, merchant_id: str, idempotency_key: str, body: dict[str, Any]) -> Response:
        if not idempotency_key or len(idempotency_key) > 255:
            return Response(400, {"error": "Idempotency-Key header is required (max 255 chars)"})
        if not isinstance(body.get("amount"), int) or body["amount"] <= 0 or len(str(body.get("card", ""))) < 12:
            return Response(400, {"error": "amount (positive integer, minor units) and card are required"})
        h, now = request_hash(body), self.clock()

        # phase 1: claim the key (or find out what happened to it)
        with self._tx() as c:
            row = c.execute("SELECT * FROM idempotency_keys WHERE merchant_id = ? AND key = ?",
                            (merchant_id, idempotency_key)).fetchone()
            if row is None:
                c.execute("INSERT INTO idempotency_keys VALUES (?, ?, ?, 'in_progress', 1, ?, NULL, NULL, NULL, ?)",
                          (merchant_id, idempotency_key, h, now + self.lease_s, now))
                fence, payment_id = 1, None
            elif row["request_hash"] != h:
                return Response(422, {"error": "Idempotency-Key was already used with a different request body"})
            elif row["state"] == "completed":
                return Response(row["response_code"], json.loads(row["response_body"]), replayed=True)
            elif row["locked_until"] > now:
                return Response(409, {"error": "a request with this Idempotency-Key is in progress"},
                                retry_after_s=round(row["locked_until"] - now, 1))
            else:  # the previous holder crashed or stalled: take over with a new fence
                fence, payment_id = row["fence"] + 1, row["payment_id"]
                c.execute("UPDATE idempotency_keys SET fence = ?, locked_until = ? WHERE merchant_id = ? AND key = ?",
                          (fence, now + self.lease_s, merchant_id, idempotency_key))

        # phase 2: create the payment record (once), linked to the key
        if payment_id is None:
            payment_id = "pay_" + uuid.uuid4().hex[:16]
            with self._tx() as c:
                self._check_fence(c, merchant_id, idempotency_key, fence)
                c.execute("INSERT INTO payments VALUES (?, ?, ?, ?, ?, 'processing', NULL, 0, ?, ?)",
                          (payment_id, merchant_id, body["amount"], body.get("currency", "usd"), str(body["card"])[-4:],
                           now, now))
                c.execute("UPDATE idempotency_keys SET payment_id = ? WHERE merchant_id = ? AND key = ?",
                          (payment_id, merchant_id, idempotency_key))
        self.crash_hook("after_payment_created")

        # phase 3: charge (PSP idempotency key = payment id, stable across every retry and takeover)
        payment = self._payment(payment_id)
        if payment["status"] == "failed":
            self._transition(payment_id, "processing")
        if self._payment(payment_id)["status"] in ("processing", "unknown"):
            self._charge(payment_id, body)
        self.crash_hook("after_charge")

        # phase 4: record the response under the fence
        payment = self._payment(payment_id)
        code = {"succeeded": 201, "declined": 402, "failed": 502, "unknown": 202}[payment["status"]]
        resp_body = self._public(payment)
        # freeze only final outcomes; unknown (202) and failed (502) stay open so a retry can settle them
        final = payment["status"] in ("succeeded", "declined")
        with self._tx() as c:
            try:
                self._check_fence(c, merchant_id, idempotency_key, fence)
            except Conflict:
                return Response(code, resp_body)  # a newer holder owns the key; our view is still correct
            if final:
                c.execute("UPDATE idempotency_keys SET state = 'completed', response_code = ?, response_body = ? "
                          "WHERE merchant_id = ? AND key = ?", (code, json.dumps(resp_body), merchant_id, idempotency_key))
            else:
                c.execute("UPDATE idempotency_keys SET locked_until = 0 WHERE merchant_id = ? AND key = ?",
                          (merchant_id, idempotency_key))
        return Response(code, resp_body)

    def get_payment(self, merchant_id: str, payment_id: str) -> Response:
        p = self._payment(payment_id)
        if p is None or p["merchant_id"] != merchant_id:
            return Response(404, {"error": "not found"})
        return Response(200, self._public(p))

    def reconcile(self, older_than_s: float = 0.0) -> int:
        """Settle payments left `unknown` or `processing` (crashed mid-charge) by asking the PSP."""
        cutoff, settled = self.clock() - older_than_s, 0
        rows = self._conn().execute("SELECT id FROM payments WHERE status IN ('unknown', 'processing') AND updated_at <= ?",
                                    (cutoff,)).fetchall()
        for r in rows:
            charge = self.psp.find(r["id"])
            if charge is None:
                # never reached the PSP: safe to mark failed (a client retry may charge again under the same key)
                settled += self._transition(r["id"], "failed", detail="reconciler: no charge at PSP")
            else:
                settled += self._transition(r["id"], charge.status, charge.id, "reconciler: found at PSP")
        return settled

    # ---- internals ---------------------------------------------------------------------------------
    def _check_fence(self, c, merchant_id: str, key: str, fence: int) -> None:
        cur = c.execute("SELECT fence FROM idempotency_keys WHERE merchant_id = ? AND key = ?", (merchant_id, key)).fetchone()
        if cur is None or cur["fence"] != fence:
            raise Conflict("lease lost")

    def _charge(self, payment_id: str, body: dict[str, Any]) -> None:
        last = None
        for attempt in range(1, self.psp_attempts + 1):
            self._conn().execute("UPDATE payments SET attempts = attempts + 1, updated_at = ? WHERE id = ?",
                                 (self.clock(), payment_id))
            try:
                ch = self.psp.charge(body["amount"], body.get("currency", "usd"), str(body["card"]), idempotency_key=payment_id)
            except PspError as exc:
                last = exc.kind
                self._attempt(payment_id, exc.kind)
                if attempt < self.psp_attempts and self.backoff_s:
                    time.sleep(self.backoff_s * 2 ** (attempt - 1))
                continue
            self._attempt(payment_id, ch.status, ch.id)
            self._transition(payment_id, ch.status, ch.id)
            return
        # out of attempts. After any timeout we can't know whether money moved: park it as unknown for the
        # reconciler. If the PSP was never reached, it's a clean failure that a retry may redo safely.
        timed_out = any(r["outcome"] == "timeout" for r in self._conn().execute(
            "SELECT outcome FROM payment_attempts WHERE payment_id = ?", (payment_id,)))
        self._transition(payment_id, "unknown" if timed_out else "failed",
                         detail=f"gave up after {self.psp_attempts} attempts ({last})")

    def _transition(self, payment_id: str, to: str, charge_id: str | None = None, detail: str = "") -> int:
        allowed_from = [s for s, tos in TRANSITIONS.items() if to in tos]
        q = f"UPDATE payments SET status = ?, psp_charge_id = COALESCE(?, psp_charge_id), updated_at = ? WHERE id = ? AND status IN ({','.join('?' * len(allowed_from))})"
        cur = self._conn().execute(q, (to, charge_id, self.clock(), payment_id, *allowed_from))
        if cur.rowcount and detail:
            self._attempt(payment_id, f"-> {to}", detail)
        return cur.rowcount

    def _attempt(self, payment_id: str, outcome: str, detail: str | None = None) -> None:
        self._conn().execute("INSERT INTO payment_attempts (payment_id, outcome, detail, created_at) VALUES (?, ?, ?, ?)",
                             (payment_id, outcome, detail, self.clock()))

    def _payment(self, payment_id: str):
        return self._conn().execute("SELECT * FROM payments WHERE id = ?", (payment_id,)).fetchone()

    @staticmethod
    def _public(p) -> dict[str, Any]:
        return {"id": p["id"], "status": p["status"], "amount": p["amount"], "currency": p["currency"],
                "card_last4": p["card_last4"], "charge_id": p["psp_charge_id"]}


class NaivePaymentService:
    """For comparison: retries on any error, no idempotency anywhere."""

    def __init__(self, psp: FakePSP, attempts: int = 3):
        self.psp, self.attempts = psp, attempts

    def create_payment(self, merchant_id: str, idempotency_key: str, body: dict[str, Any]) -> Response:
        for _ in range(self.attempts):
            try:
                ch = self.psp.charge(body["amount"], body.get("currency", "usd"), str(body["card"]))
                return Response(201 if ch.status == "succeeded" else 402, {"charge_id": ch.id, "status": ch.status})
            except PspError:
                continue
        return Response(502, {"error": "payment failed"})
