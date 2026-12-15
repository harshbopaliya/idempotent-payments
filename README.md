# Idempotent Payment Retry Service

A payment API that **never charges a customer twice**, even when networks fail, responses are
lost, clients retry, two requests race, or a handler crashes between charging the card and
recording the result.

## Overview

Clients that retry a payment after a timeout can charge a customer twice: the first request may
have reached the processor and charged the card even though the response was lost. This service
makes every retry safe. A client-supplied `Idempotency-Key` ties retries to one payment, leases
with fencing tokens handle racing or crashed handlers, and the processor receives a stable key so
a retry returns the original charge instead of creating a new one.

## Features

- Idempotency keys scoped per merchant. A replay returns the stored status and body, with an
  `Idempotent-Replayed: true` header.
- Reusing a key with a different request body is rejected with `422`.
- A concurrent duplicate gets `409` with `Retry-After` straight away. It does not wait for the
  first request to finish.
- Leases (30 seconds by default) with fencing tokens. A crashed handler is taken over by the next
  retry, and a stale handler cannot overwrite the result.
- A payment state machine (`processing`, `succeeded`, `declined`, `failed`, `unknown`) with
  transitions enforced in SQL.
- A reconciler that settles `unknown` and stuck `processing` payments by looking them up at the
  processor by key.
- An append-only `payment_attempts` table that records every processor call.
- Merchant isolation: the same key under two merchants creates two payments, and a merchant cannot
  read another merchant's payment.
- HTTP API: `POST /v1/payments` and `GET /v1/payments/{payment_id}`.

## Three places duplicates come from, three layers

```mermaid
sequenceDiagram
    participant C as Client
    participant A as Payment API
    participant DB as DB (keys, payments)
    participant P as PSP
    C->>A: POST /v1/payments  Idempotency-Key: order-42
    A->>DB: INSERT key (state=in_progress, fence=1, lease 30 s)
    Note over A,DB: same key again → replay stored response (completed)<br/>409 + Retry-After (in progress) · 422 (different body)
    A->>DB: INSERT payment pay_x (processing), link to key [fence=1]
    A->>P: charge(…, idempotency_key=pay_x)
    P--xA: timeout (the card WAS charged)
    A->>P: retry charge(…, idempotency_key=pay_x)
    P-->>A: the original charge ch_1 (no second charge)
    A->>DB: payment → succeeded; key → completed + response [only if fence still 1]
    A-->>C: 201
    C->>A: retry (its own timeout)
    A-->>C: 201, Idempotent-Replayed: true (same body)
```

1. **Client → API: idempotency keys.** `PRIMARY KEY (merchant_id, key)` makes claiming a key atomic.
   - The key row stores a SHA-256 of the request body. Reusing a key with a different body
     returns **422**. That stops a client bug from silently returning the result of a different
     payment.
   - A completed key **replays** the stored status and body, with an `Idempotent-Replayed: true`
     header.
   - A concurrent duplicate gets **409** with `Retry-After`. It is returned immediately, without
     waiting for the first request, so the duplicate never holds a connection open.
2. **Concurrent or crashed handlers: leases with fencing tokens.**
   - The key row is a 30-second lease. If a handler crashes, its lease expires. The next retry
     *takes over*, raising the fence from 1 to 2, and resumes from the recovery point. The
     payment row already exists, so the takeover doesn't create a second one.
   - A slow original handler that wakes up after the takeover can't overwrite anything, because
     every write is conditional on the fence it held (tested).
3. **API → PSP: the PSP's own idempotency key** is the payment id. It stays stable across retries
   and takeovers. Retrying after an ambiguous timeout returns the *original* charge.

## The payment state machine

```mermaid
stateDiagram-v2
    [*] --> processing
    processing --> succeeded
    processing --> declined: card declined (final)
    processing --> failed: PSP never reached (network error / 503 on every attempt)
    processing --> unknown: a timeout happened: money may have moved
    unknown --> succeeded: reconciler finds the charge
    unknown --> declined
    unknown --> failed: reconciler finds no charge
    failed --> processing: client retries the same key (safe: PSP key is stable)
```

- **`unknown` is a state of its own, not an error.** After a timeout the service *doesn't know*
  whether money moved. It returns `202` and never reports `failed`, because reporting `failed`
  invites the merchant to charge again under a new key. The reconciler later asks the PSP by key
  and settles the payment. The client's next retry then sees the final result.
- **Only final outcomes are frozen into the key** (`succeeded`, `declined`). A `502 failed`
  (the PSP was never reached) and a `202 unknown` stay open, so retrying with the same key can
  finish the job.
- State transitions are enforced in SQL (`UPDATE … WHERE status IN (allowed_from)`), so two
  writers can't move a payment through an illegal transition.

### Response codes

| Status | Meaning |
|---|---|
| `201` | Payment succeeded (first response, or a replay of it) |
| `402` | Card declined. Final, and replayed on retry |
| `202` | Outcome unknown after a timeout. The reconciler settles it |
| `502` | The PSP was never reached. Not frozen, so a retry with the same key can succeed |
| `409` | A request with the same key is still in progress. `Retry-After` is set |
| `422` | The same key was sent with a different request body |
| `400` | Missing `Idempotency-Key`, or an invalid `amount` or `card` |
| `404` | Payment not found, or it belongs to another merchant |

## Schema

```sql
idempotency_keys (merchant_id, key) PRIMARY KEY, request_hash, state in_progress|completed,
                 fence, locked_until, payment_id, response_code, response_body
payments         id, merchant_id, amount > 0, currency, card_last4, status (CHECK), psp_charge_id UNIQUE, attempts
payment_attempts payment_id, outcome, detail            -- append-only audit trail of every PSP call
```

Phases 1, 2 and 4 each run in a `BEGIN IMMEDIATE` transaction on SQLite in WAL mode: phase 1
claims the key, phase 2 creates the payment, and phase 4 records the response. The PSP call
(phase 3) is deliberately *outside* any transaction, so no DB transaction is held open across a
network call. A Postgres version would use `INSERT … ON CONFLICT DO NOTHING` and conditional
`UPDATE`s. That is a design option only; it is not implemented in this repo.

## Tech stack

- Python 3.11+, with FastAPI and Uvicorn for the HTTP layer
- SQLite through the standard-library `sqlite3` module (WAL mode, `BEGIN IMMEDIATE` transactions)
- pytest and httpx (FastAPI's `TestClient`) for tests, ruff for linting
- GitHub Actions for CI

## Project structure

```
src/payretry/
  api.py          FastAPI app: POST /v1/payments and GET /v1/payments/{payment_id}
  service.py      PaymentService (keys, leases, fencing, state machine, reconciler) and NaivePaymentService for comparison
  psp.py          FakePSP: simulated processor with fault injection and idempotent charges
tests/test_payments.py   the 16 tests
bench/chaos.py           chaos benchmark: naive vs idempotent service, 3 seeds
.github/workflows/ci.yml ruff and pytest on every push and pull request
pyproject.toml           dependencies, dev extras, ruff and pytest settings
```

## Getting started

Prerequisites: Python 3.11 or newer (CI uses 3.12).

```bash
pip install -e ".[dev]"
uvicorn --factory payretry.api:create_app --port 8060
```

The SQLite file is set by `PAYMENTS_DB` (default `payments.db`). The merchant comes from the
`X-Merchant-Id` header (default `m_demo`). The HTTP app runs against an in-process fake PSP that
fails 20% of calls, so it behaves like the chaos benchmark rather than a real processor.

```bash
curl -X POST localhost:8060/v1/payments -H 'Idempotency-Key: order-1' -H 'content-type: application/json' \
     -d '{"amount": 4999, "currency": "usd", "card": "4242424242424242"}'
```

## Testing

```bash
pytest                    # 16 tests
ruff check src tests bench
python bench/chaos.py     # the results table
```

CI (`.github/workflows/ci.yml`) runs `ruff check src tests bench` and `pytest -q` on Python 3.12.

`pytest` runs 16 tests:

- **Key handling:** a replay returns the same body; the same key with a different body gets 422.
- **Processor failures:**
  - a lost response is retried, and the PSP deduplicates it
  - three timeouts → `unknown` → the reconciler settles it → the client's retry gets 201 with
    the same payment
  - the PSP never reached → 502, and a retry with the same key succeeds
  - a decline is final
- **Concurrency:** 16 threads send the same key at once → exactly 1 charge, all successes with
  the same payment id, the rest 409 with `Retry-After`.
- **Crashes:** a crash after creating the payment, and a crash after charging, are each taken
  over once the lease expires, with 1 charge.
- **Fencing:** a stale handler that wakes up after a takeover can't overwrite the result.
- **Merchant isolation** and **input validation**.
- **Chaos:** 150 orders with 35% faults, 0 double charges, no payment left unsettled. The naive
  service double-charges under the same conditions.
- **The HTTP API.**

## Results

From `bench/chaos.py`: 150 customers each pay once, the payment processor fails 35% of calls
(network error, 503, or *charged but the response was lost*), and clients retry up to 5 times
with the same key.

| Service | Seed | Customers charged | Charged twice or more | Extra charges |
|---|---|---|---|---|
| naive (retry on error) | 1 / 2 / 3 | 150/150 | **17 / 18 / 23** | 21 / 21 / 26 |
| this service | 1 / 2 / 3 | 150/150 | **0 / 0 / 0** | 0 |

Each seed makes the same number of processor calls in both services. The difference is that the
idempotent service's retries are *safe*.

## Limitations

- **The processor is simulated.** `FakePSP` models charges, declines and faults in-process. No real
  card processor is integrated, and the 35% and 20% fault rates are simulated.
- **SQLite only.** The Postgres design above is not implemented.
- **No authentication.** The merchant is read from the `X-Merchant-Id` header and trusted as given.
- **Raw card numbers** are sent in the JSON body. The `payments` table stores only the last four
  digits.
- **The benchmark numbers** come from seeded simulation runs, not from a live processor.

## License

MIT, as declared in `pyproject.toml`. The repo has no separate LICENSE file.
