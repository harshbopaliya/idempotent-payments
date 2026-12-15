# Idempotent Payment Retry Service

A payment API that **never charges a customer twice**, even when networks fail, responses are
lost, clients retry, two requests race, or a handler crashes between charging the card and
recording the result.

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
   - A concurrent duplicate gets **409** with `Retry-After`. It doesn't wait on a lock, so it
     never holds a connection.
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

## Schema

```sql
idempotency_keys (merchant_id, key) PRIMARY KEY, request_hash, state in_progress|completed,
                 fence, locked_until, payment_id, response_code, response_body
payments         id, merchant_id, amount > 0, currency, card_last4, status (CHECK), psp_charge_id UNIQUE, attempts
payment_attempts payment_id, outcome, detail            -- append-only audit trail of every PSP call
```

Each phase runs in a `BEGIN IMMEDIATE` transaction on SQLite in WAL mode. Phase 1 claims the key,
phase 2 creates the payment, phase 4 records the response. The PSP call is deliberately *outside*
any transaction: never hold a DB transaction open across a network call. On Postgres the same
design uses `INSERT … ON CONFLICT DO NOTHING` and conditional `UPDATE`s.

## Run it

```bash
pip install -e ".[dev]"
pytest                    # 16 tests
python bench/chaos.py     # the results table
uvicorn --factory payretry.api:create_app --port 8060
curl -X POST localhost:8060/v1/payments -H 'Idempotency-Key: order-1' -H 'content-type: application/json' \
     -d '{"amount": 4999, "currency": "usd", "card": "4242424242424242"}'
```

## Tests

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
