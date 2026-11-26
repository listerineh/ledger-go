# Verified facts

Only numbers produced by a command in this repo go here, with date, machine and command. Nothing below is an estimate.

## Measured

- 2026-11-26, GitHub Actions `ubuntu-latest`, `postgres:17-alpine`, commit `2964548`: the full suite passed with `-race`, none of the 7 integration tests skipped, `govulncheck` reported no vulnerabilities. That run proves, once each:
  - 50 concurrent requests with one `Idempotency-Key` produced exactly 1 transaction and 49 replays.
  - 32 workers × 25 random two-way transfers over 8 accounts finished with no deadlock, money conserved, every balance equal to the sum of its entries, and no account below zero.
  - 4 relay workers drained the outbox (at least 120 events) with no event published twice.

### Throughput and latency — 2026-11-26, Apple M4 Pro, darwin/arm64, `postgres:17-alpine` in Docker Desktop on the same machine

`LEDGER_TEST_DATABASE_URL=… go test ./internal/integration -run '^$' -bench PostParallel -benchtime 5s -cpu 8,32`

Each post is one Postgres transaction: idempotency key, row locks, entries, balance updates and the outbox insert. Concurrency equals the `-cpu` value (goroutines in `b.RunParallel`); pool max 40 connections.

| Accounts | Concurrency | Posts/s | p50 | p99 |
|---|---|---|---|---|
| 10 (hot) | 8 | 2,221 | 3.0 ms | 10.6 ms |
| 10 (hot) | 32 | 2,060 | 4.2 ms | 207.2 ms |
| 1,000 (spread) | 8 | 3,229 | 2.4 ms | 4.2 ms |
| 1,000 (spread) | 32 | 4,004 | 7.0 ms | 18.0 ms |

Reading: with 10 accounts most transfers wait on the same row locks, so adding concurrency does not add throughput and the p99 jumps to 207 ms. That is the cost of pessimistic locking on hot accounts. With 1,000 accounts the locks rarely collide and throughput grows with concurrency.

## Pending runs

| Metric | Command | Notes |
|---|---|---|
| Repeated invariant runs with zero violations | `go test -race -count=20 -run Concurrent ./internal/integration` | report N |

## Facts about the code (not performance claims)

- Unit tests: `internal/ledger` (validation and hashing tables) and `internal/httpapi` (14 route cases) pass with `-race` on Go 1.27.4, darwin/arm64, 2026-11-26.
- Integration suite: 7 tests against real Postgres, run in CI on `postgres:17-alpine`.
