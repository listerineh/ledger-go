package integration

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/listerineh/ledger-go/internal/ledger"
)

// BenchmarkPostParallel measures end-to-end Post throughput (one Postgres
// transaction per call, including the outbox insert) with transfers between
// random pairs of `accounts` accounts. Fewer accounts = more lock contention.
//
//	LEDGER_TEST_DATABASE_URL=... go test ./internal/integration -run '^$' -bench PostParallel -benchtime 5s -cpu 8,32
func BenchmarkPostParallel(b *testing.B) {
	requireDB(b)
	for _, accounts := range []int{10, 1000} {
		b.Run(fmt.Sprintf("accounts=%d", accounts), func(b *testing.B) {
			ctx := context.Background()
			s := ledger.NewStore(pool)
			world := newAccount(b, s, "world", "USD", true)
			ids := make([]string, accounts)
			for i := range ids {
				ids[i] = newAccount(b, s, fmt.Sprint("bench-", i), "USD", false).ID
				if _, err := s.Post(ctx, transfer(uniqueKey(b, fmt.Sprint("seed", i)), world.ID, ids[i], 1_000_000_000)); err != nil {
					b.Fatal(err)
				}
			}
			var seq atomic.Int64
			var mu sync.Mutex
			var lat []time.Duration
			prefix := uniqueKey(b, "run")
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				rng := rand.New(rand.NewPCG(uint64(seq.Add(1)), 7))
				local := make([]time.Duration, 0, 1024)
				for pb.Next() {
					from := ids[rng.IntN(accounts)]
					to := ids[rng.IntN(accounts)]
					for to == from {
						to = ids[rng.IntN(accounts)]
					}
					t0 := time.Now()
					if _, err := s.Post(ctx, transfer(fmt.Sprintf("%s/%d", prefix, seq.Add(1)), from, to, 1)); err != nil {
						b.Error(err)
						return
					}
					local = append(local, time.Since(t0))
				}
				mu.Lock()
				lat = append(lat, local...)
				mu.Unlock()
			})
			b.StopTimer()
			if len(lat) == 0 {
				return
			}
			sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
			b.ReportMetric(float64(len(lat))/b.Elapsed().Seconds(), "posts/s")
			b.ReportMetric(float64(lat[len(lat)/2].Microseconds())/1000, "p50_ms")
			b.ReportMetric(float64(lat[len(lat)*99/100].Microseconds())/1000, "p99_ms")
		})
	}
}
