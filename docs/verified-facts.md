# Verified facts

Only numbers produced by a command in this repo go here, with date, machine and command. Nothing below is an estimate.

## Measured

- 2026-11-26, GitHub Actions `ubuntu-latest`, `postgres:17-alpine`, commit `2964548`: the full suite passed with `-race`, none of the 7 integration tests skipped, `govulncheck` reported no vulnerabilities. That run proves, once each:
  - 50 concurrent requests with one `Idempotency-Key` produced exactly 1 transaction and 49 replays.
  - 32 workers × 25 random two-way transfers over 8 accounts finished with no deadlock, money conserved, every balance equal to the sum of its entries, and no account below zero.
  - 4 relay workers drained the outbox (at least 120 events) with no event published twice.
- Throughput and latency (`BenchmarkPostParallel`) have not been measured yet.

## Pending runs

| Metric | Command | Notes |
|---|---|---|
| Posts per second, p50 / p99 latency (hot: 10 accounts, spread: 1,000 accounts) | `go test ./internal/integration -run '^$' -bench PostParallel -benchtime 5s -cpu 8,32` | record machine and Postgres version |
| Repeated invariant runs with zero violations | `go test -race -count=20 -run Concurrent ./internal/integration` | report N |

## Facts about the code (not performance claims)

- Unit tests: `internal/ledger` (validation and hashing tables) and `internal/httpapi` (14 route cases) pass with `-race` on Go 1.27.4, darwin/arm64, 2026-11-26.
- Integration suite: 7 tests against real Postgres, run in CI on `postgres:17-alpine`.
