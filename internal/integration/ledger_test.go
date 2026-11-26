// Package integration exercises the ledger against a real Postgres.
// Set LEDGER_TEST_DATABASE_URL to run; the database's public schema is wiped.
package integration

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"

	"github.com/listerineh/ledger-go/internal/ledger"
	"github.com/listerineh/ledger-go/internal/outbox"
	"github.com/listerineh/ledger-go/migrations"
)

var pool *pgxpool.Pool

func TestMain(m *testing.M) {
	dsn := os.Getenv("LEDGER_TEST_DATABASE_URL")
	if dsn == "" {
		os.Exit(m.Run()) // every test skips via requireDB
	}
	ctx := context.Background()
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		panic(err)
	}
	cfg.MaxConns = 40
	pool, err = pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		panic(err)
	}
	if _, err := pool.Exec(ctx, "DROP SCHEMA public CASCADE; CREATE SCHEMA public"); err != nil {
		panic(err)
	}
	if _, err := migrations.Up(ctx, pool); err != nil {
		panic(err)
	}
	code := m.Run()
	pool.Close()
	os.Exit(code)
}

func requireDB(t testing.TB) {
	t.Helper()
	if pool == nil {
		t.Skip("LEDGER_TEST_DATABASE_URL not set")
	}
}

func newAccount(t testing.TB, s *ledger.Store, name, currency string, allowNegative bool) ledger.Account {
	t.Helper()
	acc, err := s.CreateAccount(context.Background(), ledger.NewAccount{Name: name, Currency: currency, AllowNegative: allowNegative})
	if err != nil {
		t.Fatalf("create account: %v", err)
	}
	return acc
}

func transfer(key, from, to string, amount int64) ledger.PostRequest {
	return ledger.PostRequest{
		IdempotencyKey: key,
		Entries: []ledger.EntryInput{
			{AccountID: from, Amount: -amount, Currency: "USD"},
			{AccountID: to, Amount: amount, Currency: "USD"},
		},
	}
}

func uniqueKey(t testing.TB, suffix string) string {
	return fmt.Sprintf("%s/%s/%d", t.Name(), suffix, time.Now().UnixNano())
}

func balance(t testing.TB, s *ledger.Store, id string) int64 {
	t.Helper()
	acc, err := s.GetAccount(context.Background(), id)
	if err != nil {
		t.Fatalf("get account: %v", err)
	}
	return acc.Balance
}

func TestMigrationsAreIdempotent(t *testing.T) {
	requireDB(t)
	applied, err := migrations.Up(context.Background(), pool)
	if err != nil || len(applied) != 0 {
		t.Fatalf("second Up applied %v, err %v", applied, err)
	}
}

func TestPostMovesMoneyAndWritesOutboxEvent(t *testing.T) {
	requireDB(t)
	ctx := context.Background()
	s := ledger.NewStore(pool)
	world := newAccount(t, s, "world", "USD", true)
	alice := newAccount(t, s, "alice", "USD", false)

	res, err := s.Post(ctx, transfer(uniqueKey(t, "fund"), world.ID, alice.ID, 1_000))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	if res.Replayed || len(res.Transaction.Entries) != 2 {
		t.Fatalf("unexpected result %+v", res)
	}
	if got := balance(t, s, alice.ID); got != 1_000 {
		t.Fatalf("alice balance = %d, want 1000", got)
	}
	if got := balance(t, s, world.ID); got != -1_000 {
		t.Fatalf("world balance = %d, want -1000", got)
	}
	var events int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE aggregate_id = $1 AND event_type = $2`,
		res.Transaction.ID, ledger.EventTransactionPosted).Scan(&events); err != nil {
		t.Fatal(err)
	}
	if events != 1 {
		t.Fatalf("outbox events = %d, want 1", events)
	}
}

func TestPostErrors(t *testing.T) {
	requireDB(t)
	ctx := context.Background()
	s := ledger.NewStore(pool)
	usd := newAccount(t, s, "usd", "USD", false)
	usd2 := newAccount(t, s, "usd2", "USD", false)
	eur := newAccount(t, s, "eur", "EUR", true)
	missing := "00000000-0000-0000-0000-000000000000"

	tests := []struct {
		name string
		req  ledger.PostRequest
		want error
	}{
		{"insufficient funds", transfer(uniqueKey(t, "a"), usd.ID, usd2.ID, 1), ledger.ErrInsufficientFunds},
		{"unknown account", transfer(uniqueKey(t, "b"), missing, usd.ID, 1), ledger.ErrAccountNotFound},
		{"currency mismatch", transfer(uniqueKey(t, "c"), eur.ID, usd.ID, 1), ledger.ErrCurrencyMismatch},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := s.Post(ctx, tt.req)
			if !errors.Is(err, tt.want) {
				t.Fatalf("err = %v, want %v", err, tt.want)
			}
			var n int
			if err := pool.QueryRow(ctx, `SELECT count(*) FROM idempotency_keys WHERE key = $1`, tt.req.IdempotencyKey).Scan(&n); err != nil {
				t.Fatal(err)
			}
			if n != 0 {
				t.Fatal("a failed post must not keep its idempotency key, so the client can retry")
			}
		})
	}
}

func TestIdempotentReplayAndKeyReuse(t *testing.T) {
	requireDB(t)
	ctx := context.Background()
	s := ledger.NewStore(pool)
	world := newAccount(t, s, "world", "USD", true)
	bob := newAccount(t, s, "bob", "USD", false)
	key := uniqueKey(t, "k")

	first, err := s.Post(ctx, transfer(key, world.ID, bob.ID, 500))
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.Post(ctx, transfer(key, world.ID, bob.ID, 500))
	if err != nil {
		t.Fatal(err)
	}
	if !second.Replayed || second.Transaction.ID != first.Transaction.ID || len(second.Transaction.Entries) != 2 {
		t.Fatalf("replay = %+v, want same transaction %s", second, first.Transaction.ID)
	}
	if got := balance(t, s, bob.ID); got != 500 {
		t.Fatalf("balance after replay = %d, want 500", got)
	}
	if _, err := s.Post(ctx, transfer(key, world.ID, bob.ID, 501)); !errors.Is(err, ledger.ErrIdempotencyConflict) {
		t.Fatalf("reuse with different body: err = %v, want ErrIdempotencyConflict", err)
	}
}

// Many clients retry the same request at the same moment: exactly one posts.
func TestConcurrentRetriesWithSameKeyPostOnce(t *testing.T) {
	requireDB(t)
	ctx := context.Background()
	s := ledger.NewStore(pool)
	world := newAccount(t, s, "world", "USD", true)
	carol := newAccount(t, s, "carol", "USD", false)
	key := uniqueKey(t, "k")

	const callers = 50
	var created, replayed atomic.Int32
	ids := make([]string, callers)
	g, gctx := errgroup.WithContext(ctx)
	for i := range callers {
		g.Go(func() error {
			res, err := s.Post(gctx, transfer(key, world.ID, carol.ID, 700))
			if err != nil {
				return fmt.Errorf("caller %d: %w", i, err)
			}
			ids[i] = res.Transaction.ID
			if res.Replayed {
				replayed.Add(1)
			} else {
				created.Add(1)
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		t.Fatal(err)
	}
	if created.Load() != 1 || replayed.Load() != callers-1 {
		t.Fatalf("created=%d replayed=%d, want 1 and %d", created.Load(), replayed.Load(), callers-1)
	}
	for _, id := range ids {
		if id != ids[0] {
			t.Fatalf("callers saw different transactions: %s vs %s", id, ids[0])
		}
	}
	if got := balance(t, s, carol.ID); got != 700 {
		t.Fatalf("balance = %d, want 700", got)
	}
}

// Random transfers in both directions between a small set of accounts, from
// many goroutines. Afterwards: money is conserved, every stored balance equals
// the sum of its entries, and no account without overdraft went negative.
func TestConcurrentTransfersPreserveInvariants(t *testing.T) {
	requireDB(t)
	ctx := context.Background()
	s := ledger.NewStore(pool)
	world := newAccount(t, s, "world", "USD", true)
	const nAccounts, workers, perWorker = 8, 32, 25
	accounts := make([]string, nAccounts)
	for i := range accounts {
		accounts[i] = newAccount(t, s, fmt.Sprintf("acc-%d", i), "USD", false).ID
		if _, err := s.Post(ctx, transfer(uniqueKey(t, fmt.Sprint("seed", i)), world.ID, accounts[i], 1_000)); err != nil {
			t.Fatal(err)
		}
	}

	var posted, rejected atomic.Int64
	g, gctx := errgroup.WithContext(ctx)
	for w := range workers {
		g.Go(func() error {
			rng := rand.New(rand.NewPCG(uint64(w), 42))
			for i := range perWorker {
				from, to := accounts[rng.IntN(nAccounts)], accounts[rng.IntN(nAccounts)]
				if from == to {
					continue
				}
				_, err := s.Post(gctx, transfer(fmt.Sprintf("%s/w%d/%d", t.Name(), w, i), from, to, int64(rng.IntN(400)+1)))
				switch {
				case err == nil:
					posted.Add(1)
				case errors.Is(err, ledger.ErrInsufficientFunds):
					rejected.Add(1)
				default:
					return fmt.Errorf("worker %d transfer %d: %w", w, i, err)
				}
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		t.Fatalf("unexpected error (deadlock or serialization failure?): %v", err)
	}
	t.Logf("posted=%d rejected_insufficient=%d", posted.Load(), rejected.Load())

	var total int64
	for _, id := range accounts {
		b := balance(t, s, id)
		if b < 0 {
			t.Fatalf("account %s went negative: %d", id, b)
		}
		total += b
	}
	if total != nAccounts*1_000 {
		t.Fatalf("money not conserved: total=%d, want %d", total, nAccounts*1_000)
	}
	var drift int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM accounts a
		WHERE a.balance <> COALESCE((SELECT sum(amount) FROM entries e WHERE e.account_id = a.id), 0)`).Scan(&drift); err != nil {
		t.Fatal(err)
	}
	if drift != 0 {
		t.Fatalf("%d accounts have a balance that differs from their entries", drift)
	}
	var unbalanced int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM (SELECT transaction_id FROM entries GROUP BY transaction_id, currency HAVING sum(amount) <> 0) x`).
		Scan(&unbalanced); err != nil {
		t.Fatal(err)
	}
	if unbalanced != 0 {
		t.Fatalf("%d transactions do not sum to zero", unbalanced)
	}
}

type recordingPublisher struct {
	mu   sync.Mutex
	seen map[int64]int
}

func (p *recordingPublisher) Publish(_ context.Context, events []outbox.Event) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, e := range events {
		p.seen[e.ID]++
	}
	return nil
}

// Several relay workers drain the outbox concurrently; SKIP LOCKED must hand
// each event to exactly one of them.
func TestOutboxRelayPublishesEachEventOnce(t *testing.T) {
	requireDB(t)
	ctx := context.Background()
	s := ledger.NewStore(pool)
	world := newAccount(t, s, "world", "USD", true)
	dave := newAccount(t, s, "dave", "USD", false)
	for i := range 120 {
		if _, err := s.Post(ctx, transfer(uniqueKey(t, fmt.Sprint(i)), world.ID, dave.ID, 1)); err != nil {
			t.Fatal(err)
		}
	}

	pub := &recordingPublisher{seen: map[int64]int{}}
	relay := outbox.NewRelay(pool, pub, 7, 10*time.Millisecond, nil)
	g, gctx := errgroup.WithContext(ctx)
	for range 4 {
		g.Go(func() error {
			for {
				n, err := relay.PublishBatch(gctx)
				if err != nil {
					return err
				}
				if n == 0 {
					return nil
				}
			}
		})
	}
	if err := g.Wait(); err != nil {
		t.Fatal(err)
	}

	var pending int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE published_at IS NULL`).Scan(&pending); err != nil {
		t.Fatal(err)
	}
	if pending != 0 {
		t.Fatalf("%d events left unpublished", pending)
	}
	for id, n := range pub.seen {
		if n != 1 {
			t.Fatalf("event %d published %d times", id, n)
		}
	}
	if len(pub.seen) < 120 {
		t.Fatalf("published %d events, want at least 120", len(pub.seen))
	}
}
