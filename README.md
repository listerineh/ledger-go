# ledger-go

[English](#english) · [Español](#español)

## English

A double-entry payments ledger in Go and Postgres. Every transaction is a set of entries that sum to zero per currency, posted atomically, exactly once per `Idempotency-Key`, with its event written to a transactional outbox in the same database transaction.

- **Go 1.27**, stdlib `net/http` routing, `pgx/v5`, `errgroup`, structured logs with `slog`.
- **Postgres 17**: balances, entries, idempotency keys and outbox in one schema; embedded SQL migrations applied under an advisory lock.
- **No ORM, no code generator**: about 300 lines of SQL-in-Go in `internal/ledger/store.go`.

### How a transfer is posted

```
client ── POST /transactions (Idempotency-Key) ──► API
  BEGIN
    INSERT idempotency key            ← a concurrent retry with the same key waits here
    SELECT accounts … ORDER BY id FOR UPDATE   ← same lock order for every transfer: no deadlocks
    check currency and overdraft
    INSERT transaction + entries, UPDATE balances
    INSERT outbox event
  COMMIT
relay workers ── SELECT … FOR UPDATE SKIP LOCKED ──► publish ──► mark published
```

### Guarantees and how they are tested

| Guarantee | Test (`internal/integration`, real Postgres) |
|---|---|
| Entries sum to zero per currency | `TestPostRequestValidate` (table), `TestConcurrentTransfersPreserveInvariants` |
| No overdraft on accounts without `allow_negative` (also a `CHECK` constraint) | `TestPostErrors`, concurrent invariant test |
| Stored balance always equals the sum of its entries | concurrent invariant test |
| 50 simultaneous retries with one key post exactly once | `TestConcurrentRetriesWithSameKeyPostOnce` |
| Same key with a different body is rejected | `TestIdempotentReplayAndKeyReuse` |
| A failed post does not burn the key, so the client can retry | `TestPostErrors` |
| Every outbox event is published by exactly one relay worker | `TestOutboxRelayPublishesEachEventOnce` |
| No deadlocks under 32 concurrent workers doing transfers in both directions | concurrent invariant test fails on any unexpected error |

All tests run with `-race`. CI fails if an integration test is skipped.

### API

| Method | Path | Notes |
|---|---|---|
| `POST` | `/accounts` | `{"name","currency","allow_negative"}` |
| `GET` | `/accounts/{id}` | balance in minor units |
| `GET` | `/accounts/{id}/entries?limit=50` | newest first |
| `POST` | `/transactions` | requires `Idempotency-Key`; `201` created, `200` + `Idempotent-Replayed: true` on replay, `409` insufficient funds, `422` invalid or key reuse |
| `GET` | `/healthz` | pings the database |

### Run it

```bash
docker compose up --build
curl -s localhost:8080/accounts -d '{"name":"cash","currency":"USD","allow_negative":true}'
```

### Test and benchmark

```bash
go test -race ./...                       # unit tests; integration tests skip without a database
docker compose up -d db
export LEDGER_TEST_DATABASE_URL='postgres://ledger:ledger@localhost:5432/ledger?sslmode=disable'
go test -race -count=1 ./...              # everything, against Postgres (wipes the public schema)
go test ./internal/integration -run '^$' -bench PostParallel -benchtime 5s -cpu 8,32
```

The benchmark reports `posts/s`, `p50_ms` and `p99_ms` for a hot set (10 accounts) and a spread set (1,000 accounts).

### Design decisions

- **Pessimistic row locks in id order** instead of `SERIALIZABLE` with retries. Throughput drops when many transfers hit the same account, but there are no retry loops and no deadlocks to handle.
- **Denormalized balance column** updated in the same transaction as the entries. Reads are O(1) instead of summing entries, at the cost of one extra `UPDATE` per account; a test checks that the two never drift.
- **Idempotency key claimed with `INSERT … ON CONFLICT DO NOTHING` inside the transaction.** Concurrent duplicates wait on the unique index instead of racing; the key commits only with a successful post.
- **Outbox with at-least-once delivery.** An event can be published twice if the relay crashes between publish and commit; consumers dedupe on the event id. That is cheaper than distributed transactions with a broker.
- **Plain SQL and embedded migrations** instead of sqlc and goose: fewer tools to install, and the locking SQL stays visible in one file.

### License

MIT

---

## Español

Un ledger de pagos de doble partida en Go y Postgres. Cada transacción es un conjunto de asientos que suman cero por moneda, se registra de forma atómica, exactamente una vez por `Idempotency-Key`, y su evento se escribe en un outbox transaccional dentro de la misma transacción de base de datos.

- **Go 1.27**, ruteo de `net/http` estándar, `pgx/v5`, `errgroup` y logs estructurados con `slog`.
- **Postgres 17**: saldos, asientos, llaves de idempotencia y outbox en un solo esquema; migraciones SQL embebidas, aplicadas bajo un advisory lock.

### Garantías y cómo se prueban

- Los asientos suman cero por moneda (tests de tabla y test concurrente).
- Ninguna cuenta sin `allow_negative` queda en negativo (validación más un `CHECK` en la base).
- El saldo guardado siempre es igual a la suma de sus asientos.
- 50 reintentos simultáneos con la misma llave registran una sola transacción.
- La misma llave con otro cuerpo se rechaza; un posteo fallido no consume la llave.
- Cada evento del outbox lo publica exactamente un worker del relay.
- Sin deadlocks con 32 workers haciendo transferencias en ambos sentidos.

Todo corre con `-race`, y CI falla si algún test de integración se salta.

### Cómo correrlo

```bash
docker compose up --build
go test -race ./...
docker compose up -d db
export LEDGER_TEST_DATABASE_URL='postgres://ledger:ledger@localhost:5432/ledger?sslmode=disable'
go test -race -count=1 ./...
go test ./internal/integration -run '^$' -bench PostParallel -benchtime 5s -cpu 8,32
```

### Decisiones de diseño

- **Locks pesimistas en orden de id** en vez de `SERIALIZABLE` con reintentos: menos throughput cuando muchas transferencias tocan la misma cuenta, pero sin bucles de reintento ni deadlocks.
- **Columna de saldo desnormalizada**, actualizada en la misma transacción: lectura O(1) a cambio de un `UPDATE` extra por cuenta; un test verifica que nunca se desvía de los asientos.
- **Llave de idempotencia reclamada con `INSERT … ON CONFLICT DO NOTHING` dentro de la transacción**: los duplicados concurrentes esperan en el índice único en vez de competir.
- **Outbox con entrega al-menos-una-vez**: si el relay cae entre publicar y confirmar, el evento se publica de nuevo; los consumidores deduplican por id.
- **SQL plano y migraciones embebidas** en vez de sqlc y goose: menos herramientas y el SQL de locking visible en un solo archivo.

### Licencia

MIT
