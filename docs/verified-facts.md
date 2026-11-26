# Verified facts

Only numbers produced by a command in this repo go here, with date, machine and command. Nothing below is an estimate.

## Measured

_None yet._ The integration tests and the benchmark have not run against Postgres (the development sandbox could not start a database).

## Pending runs

| Metric | Command | Notes |
|---|---|---|
| Invariant checks pass under concurrency | `go test -race -count=1 ./internal/integration` | 32 workers × 25 transfers, 8 accounts |
| Posts per second, p50 / p99 latency (hot: 10 accounts, spread: 1,000 accounts) | `go test ./internal/integration -run '^$' -bench PostParallel -benchtime 5s -cpu 8,32` | record machine and Postgres version |
| Repeated invariant runs with zero violations | `go test -race -count=20 -run Concurrent ./internal/integration` | report N |

## Facts about the code (not performance claims)

- Unit tests: `internal/ledger` (validation and hashing tables) and `internal/httpapi` (14 route cases) pass with `-race` on Go 1.27.4, darwin/arm64, 2026-11-26.
- Integration suite: 7 tests against real Postgres, run in CI on `postgres:17-alpine`.
