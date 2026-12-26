# Distributed Payments & Ledger Engine

A personal multi-service double-entry payments and ledger platform written in Go. Six services communicate over HTTP, mTLS gRPC (Protobuf), and NATS JetStream, backed by isolated per-service PostgreSQL databases, Redis, and OpenTelemetry observability.

The project focuses on one core reliability question: **if the wallet moves money and the reply is lost (or a worker crashes mid-saga), how does the system finish the transfer safely without charging twice?**

## Architecture

```mermaid
flowchart TD
    C["Client with Idempotency-Key"] --> G["gateway (:8080)"]
    A["auth (:8082) issues EdDSA JWTs"] -.-> C
    G --> T["transfer (:8083) stores request & screens risk"]
    T -->|"mTLS gRPC"| W["wallet (:8081 / gRPC :9081) holds, captures & releases"]
    W --> WD[("Wallet PostgreSQL\nledger, holds & outbox")]
    T --> TD[("Transfer PostgreSQL\nsaga state & outbox")]
    WD --> R["Outbox Relay\n(FOR UPDATE SKIP LOCKED)"]
    TD --> R
    R -->|"Nats-Msg-Id"| N["NATS JetStream"]
    N --> E["notification (:8084)\nemail, retries & DLQ"]
    N --> H["webhook (:8085)\nsigned HTTP delivery & replay"]
```

Each service owns its own PostgreSQL database and communicates synchronously over mTLS gRPC or asynchronously via a transactional outbox relayed to NATS JetStream durable consumers.

| Service | Ports | Responsibility |
| --- | --- | --- |
| `gateway` | `8080` (internal `9080`) | Public edge: JWT verification, Redis rate limiting, CORS, timeouts, and reverse proxy |
| `auth` | `8082` | User accounts, Argon2id password hashing, EdDSA access tokens, and rotating refresh tokens |
| `transfer` | `8083` | Saga-orchestrated transfers (hold, capture/release, compensation), Redis velocity checks, risk rules, and manual review |
| `wallet` | `8081`, gRPC `9081` | Double-entry ledger, row-locked ACID transfers, holds, idempotency, FX conversion, reconciliation, and CSV statements |
| `notification` | `8084` | Idempotent event consumers, exponential-backoff retries, and dead-letter queue handling |
| `webhook` | `8085` | Signed outbound webhook deliveries, delivery logs, and replay |

Utility binaries under `cmd/` (`devca`, `chaos`, `eventlog`, `webhook-receiver`) support local mTLS certificates, fault injection, and delivery inspection.

## Transfer API & Idempotency Contract

- `POST /v1/transfers` requires an `Idempotency-Key` header (1–255 chars) and JSON body `{from, to, amount, currency}` (`amount` is positive `int64` minor units up to `MaxAmount = 100_000_000`, `currency` is a 3-letter ISO 4217 code).
- Successful creation returns **`202 Accepted`** with a `Location: /v1/transfers/{id}` header for polling `GET /v1/transfers/{id}`. Accepted means processing is asynchronous and the transfer state may still change.
- Retrying with the same user, `Idempotency-Key`, and request terms returns the existing transfer (reflecting its current state) with header **`Idempotent-Replayed: true`**.
- Reusing the same `Idempotency-Key` with a different `from`, `to`, `amount`, or `currency` returns **`422 Unprocessable Entity`** (`idempotency_key_reused`).
- Internal review endpoints (`POST /internal/transfers/{id}/approve` and `/reject`) are not routed by `gateway`.

**Two distinct idempotency mechanisms** are used across services:

- **`transfer`**: stores a durable `(user_id, idempotency_key)` uniqueness constraint directly on the `transfers` table (`db/transfer/queries/transfers.sql`).
- **`wallet`**: uses `internal/platform/idempotency/store.go`, which writes the `idempotency_keys` completion record and response body in the same PostgreSQL transaction as the ledger effect, with an optional Redis cache for fast replay of completed responses.

## Double-Entry Hold / Capture / Release Accounting

Stored ledger entries always use a positive `int64` amount and a `debit` or `credit` direction, and PostgreSQL enforces zero-sum balance per transaction and currency at commit. The table below shows **net balance changes** (in minor units) for a `1,500` USD-cent (`$15.00`) transfer:

| Operation | Sender | System `holds` | Receiver | Sum |
| --- | ---: | ---: | ---: | ---: |
| Hold (`debit` sender, `credit` holds) | `-1,500` | `+1,500` | `0` | `0` |
| Capture after hold (`debit` holds, `credit` receiver) | `0` | `-1,500` | `+1,500` | `0` |
| Release after hold — alternative (`debit` holds, `credit` sender) | `+1,500` | `-1,500` | `0` | `0` |

An open hold is settled exactly once — either captured **or** released, never both. A release always succeeds even if the sender wallet was later frozen. Any post-completion refund is modeled as a separate compensating transaction with its own ID and audit trail.

## Saga State Transitions

Defined in [`internal/transfer/state.go`](internal/transfer/state.go) and driven by [`internal/transfer/saga.go`](internal/transfer/saga.go):

```text
pending      -> funds_held   -> completed
pending      -> failed                          (risk denial or rejected hold)
pending      -> in_review    -> funds_held      (manual approval)
in_review    -> compensating -> reversed        (manual rejection or review timeout)
funds_held   -> compensating -> reversed        (definitive capture rejection, e.g. frozen receiver)
```

- `pending`: risk engine runs before money moves. `deny` fails without holding; `review` still places a hold and parks in `in_review` (default 24h timeout).
- `funds_held`: calls idempotent `Capture`. Only definitive gRPC rejections (`FailedPrecondition`, `NotFound`, `InvalidArgument`) trigger compensation.
- `compensating`: retries idempotent `Release` until it succeeds.

## Recovery Walkthrough: Lost Capture Reply & Worker Crash

1. **Wallet commits capture, reply is lost (timeout / network drop):**  
   A gRPC timeout never proves the wallet did *not* commit. The orchestrator keeps the transfer in `funds_held` and schedules an exponential-backoff retry (with jitter) rather than creating a new transfer or releasing the hold. Because the wallet uses the **transfer ID as the hold ID**, retrying `Capture(hold_id, to_wallet_id)` locks the hold row (`LockHold`), sees `status == 'captured'` and the same `settled_to`, and returns the existing result with no second debit/credit. A conflicting settlement (e.g., trying to release a captured hold) fails with `ErrHoldSettled`.
2. **Worker crashes after calling the wallet, before updating saga state:**  
   `ClaimTransfers` leases due rows with `FOR UPDATE SKIP LOCKED`, pushing `next_attempt_at` forward and incrementing `version`. After the lease expires, another worker reclaims the transfer and re-runs the step idempotently. If the crashed worker wakes up and calls `Advance`, the `WHERE id = $1 AND state = $2 AND version = $3` predicate returns no rows (`ErrStale`), preventing a stale overwrite.  
   See `TestSagaResumesAfterCrash` in [`internal/transfer/saga_test.go`](internal/transfer/saga_test.go), which verifies lease takeover, duplicate idempotent `Hold` invocation (called twice, placed once, ends `completed`/`captured`), and `ErrStale` rejection.
3. **Concurrent opposite-order transfers:**  
   Direct wallet transfers (`internal/wallet/transfer.go`) acquire `FOR UPDATE` row locks via `lockInOrder` (lower UUID bytes first) and verify `balance >= amount` under lock, eliminating opposite-order deadlock cycles. Hold placement locks the source account row; hold settlement locks the hold row.

## Core Invariants & Delivery Boundaries

- **Integer Minor Units**: Monetary amounts are `int64` minor units, never floating-point.
- **Zero-Sum Double-Entry Ledger**: Account balances derive from append-only entries, and deferred database constraints enforce per-transaction balance per currency at commit.
- **mTLS gRPC**: Internal service-to-service RPC uses mutual TLS (local dev CA via `cmd/devca`). mTLS authenticates peers; services still enforce authorization, deadlines, and idempotency.
- **Where Redis Is Used**: Rate limiting (`gateway`), velocity/risk inputs (`transfer`), and optional fast-path response caching for completed `wallet` idempotency keys. Authoritative ledger, saga, and outbox state lives in PostgreSQL.
- **Outbox & At-Least-Once Delivery**: [`internal/platform/outbox/relay.go`](internal/platform/outbox/relay.go) provides **at-least-once** publishing to NATS JetStream (with `Nats-Msg-Id` set to `event_id` for broker deduplication within JetStream's dedup window).
  - Downstream consumers deduplicate locally in PostgreSQL (`notification`: `ON CONFLICT (stream, seq)` and `ON CONFLICT (event_id)`; `webhook`: `ON CONFLICT (endpoint_id, event_id)`).
  - **External side-effect boundary**: delivery is *not* end-to-end exactly-once across external SMTP servers or partner HTTP webhooks—a crash between remote acceptance and local DB commit can still cause a duplicate delivery. Outbound webhooks are signed and support delivery logs and manual replay; failed notifications retry with backoff and move to a dead-letter table.
  - **Relay lock trade-off**: `PublishBatch` currently holds `FOR UPDATE SKIP LOCKED` row locks in PostgreSQL while publishing sequentially to JetStream (so no later event in the batch overtakes a failed one). Monitor lock contention and outbox lag under elevated broker latency.

## Reconciliation (5 Read-Only Snapshot Checks)

[`internal/wallet/reconcile.go`](internal/wallet/reconcile.go) runs five SQL invariant checks inside a single `Repeatable Read`, `ReadOnly` transaction snapshot so concurrent commits cannot look like discrepancies:

| Check | Invariant Verified |
| --- | --- |
| `trial_balance` | Sum of signed entries (`debit - credit`) equals `0` per currency across all entries |
| `unbalanced_transaction` | Sum of signed entries equals `0` per `(transaction_id, currency)` |
| `overdrawn_wallet` | No customer wallet (`accounts.kind = 'wallet'`) has `balance < 0` |
| `holds_account` | System `holds` account balance equals the sum of open holds (`status = 'held'`) per currency |
| `outbox_lag` | No unpublished outbox row has been waiting longer than 5 minutes (`300` seconds) |

The `reconciliation_discrepancies` Prometheus gauge reports the count from the latest succeeded `reconcile` job run (or `NaN` if unknown). Double-entry balance checks alone cannot catch paying the wrong recipient, so business intent and identities should be reconciled alongside ledger invariants.

## Key Code Entry Points

| Area | Path |
| --- | --- |
| Transfer HTTP API & idempotency replay / 422 | [`internal/transfer/http.go`](internal/transfer/http.go) |
| Saga state machine & orchestrator loop | [`internal/transfer/state.go`](internal/transfer/state.go), [`internal/transfer/saga.go`](internal/transfer/saga.go) |
| Crash-recovery test (`TestSagaResumesAfterCrash`) | [`internal/transfer/saga_test.go`](internal/transfer/saga_test.go) |
| Hold / capture / release ledger logic | [`internal/wallet/holds.go`](internal/wallet/holds.go) |
| Deadlock-free direct transfer (`lockInOrder`) | [`internal/wallet/transfer.go`](internal/wallet/transfer.go) |
| 5-check snapshot reconciliation & gauge | [`internal/wallet/reconcile.go`](internal/wallet/reconcile.go) |
| Transactional outbox relay | [`internal/platform/outbox/relay.go`](internal/platform/outbox/relay.go) |
| Wallet Postgres + Redis idempotency store | [`internal/platform/idempotency/store.go`](internal/platform/idempotency/store.go) |

## Repository Map

```text
api/           .http request collections for manual testing
chaos/         game-day chaos scripts and saga fault injection
cmd/           service entrypoints (gateway, wallet, auth, transfer, notification, webhook, devca, chaos, eventlog, webhook-receiver)
db/            per-service SQL migrations and sqlc query definitions
deploy/        Docker Compose Postgres init, Prometheus, Grafana, Kind, Helm charts, and Toxiproxy config
gen/           generated Protobuf and gRPC Go stubs
internal/      domain logic, sqlc stores, and shared platform packages (authn, grpcx, idempotency, mtls, outbox, telemetry)
loadtest/      k6 load-testing scripts
proto/         Protobuf service contracts managed with buf
scripts/       helper scripts for local traffic and verification
```

## Quick Start

Requirements: Go `1.26+`, Docker, and `make`. (`golang-migrate`, `sqlc`, and `buf` CLIs are only needed when modifying migrations, SQL queries, or `.proto` contracts.)

```bash
make keys certs
docker compose --profile app up -d --build --wait
```

Send requests using the `.http` collections in [`api/`](api), starting with [`api/gateway.http`](api/gateway.http).

To run a single service from source while infrastructure runs in Docker:

```bash
docker compose up -d
make run-wallet   # or run-auth, run-transfer, run-notification, run-gateway, run-webhook
```

## Testing & Verification

```bash
make test             # fast unit tests
make test-integration # integration tests against ephemeral PostgreSQL, Redis, and NATS containers
make test-race        # full suite with the Go race detector
make loadtest         # k6 transfer load test against the running compose stack
```

## License

[MIT](LICENSE)
