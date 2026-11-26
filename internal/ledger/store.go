package ledger

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// EventTransactionPosted is written to the outbox in the same database
// transaction as the entries, so the event exists if and only if the money moved.
const EventTransactionPosted = "transaction.posted"

type Store struct {
	pool *pgxpool.Pool
}

func NewStore(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

func (s *Store) CreateAccount(ctx context.Context, in NewAccount) (Account, error) {
	if err := in.Validate(); err != nil {
		return Account{}, err
	}
	var a Account
	err := s.pool.QueryRow(ctx, `
		INSERT INTO accounts (name, currency, allow_negative) VALUES ($1, $2, $3)
		RETURNING id::text, name, currency, allow_negative, balance, created_at`,
		in.Name, in.Currency, in.AllowNegative,
	).Scan(&a.ID, &a.Name, &a.Currency, &a.AllowNegative, &a.Balance, &a.CreatedAt)
	if err != nil {
		return Account{}, fmt.Errorf("insert account: %w", err)
	}
	return a, nil
}

func (s *Store) GetAccount(ctx context.Context, id string) (Account, error) {
	if !ValidID(id) {
		return Account{}, ErrAccountNotFound
	}
	var a Account
	err := s.pool.QueryRow(ctx, `
		SELECT id::text, name, currency, allow_negative, balance, created_at FROM accounts WHERE id = $1`, id,
	).Scan(&a.ID, &a.Name, &a.Currency, &a.AllowNegative, &a.Balance, &a.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Account{}, ErrAccountNotFound
	}
	if err != nil {
		return Account{}, fmt.Errorf("select account %s: %w", id, err)
	}
	return a, nil
}

func (s *Store) ListEntries(ctx context.Context, accountID string, limit int) ([]Entry, error) {
	if _, err := s.GetAccount(ctx, accountID); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `
		SELECT e.id, e.transaction_id::text, e.account_id::text, e.amount, e.currency, t.created_at
		FROM entries e JOIN transactions t ON t.id = e.transaction_id
		WHERE e.account_id = $1 ORDER BY e.id DESC LIMIT $2`, accountID, limit)
	if err != nil {
		return nil, fmt.Errorf("select entries: %w", err)
	}
	entries, err := pgx.CollectRows(rows, scanEntry)
	if err != nil {
		return nil, fmt.Errorf("scan entries: %w", err)
	}
	return entries, nil
}

func scanEntry(row pgx.CollectableRow) (Entry, error) {
	var e Entry
	err := row.Scan(&e.ID, &e.TransactionID, &e.AccountID, &e.Amount, &e.Currency, &e.CreatedAt)
	return e, err
}

// Post records a balanced transaction exactly once per idempotency key.
//
// Concurrency model (READ COMMITTED):
//  1. INSERT the idempotency key. A concurrent request with the same key blocks
//     on the unique index until the first one commits or rolls back, then
//     either sees the committed row (replay) or takes over (first one failed).
//  2. Lock the touched accounts with SELECT ... FOR UPDATE in id order, so two
//     transfers A->B and B->A always lock in the same order and cannot deadlock.
//  3. Check currencies and balances, write entries, balances and the outbox event,
//     and commit once.
func (s *Store) Post(ctx context.Context, req PostRequest) (PostResult, error) {
	if err := req.Validate(); err != nil {
		return PostResult{}, err
	}
	hash := req.Hash()

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return PostResult{}, fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	tag, err := tx.Exec(ctx, `
		INSERT INTO idempotency_keys (key, request_hash) VALUES ($1, $2) ON CONFLICT (key) DO NOTHING`,
		req.IdempotencyKey, hash)
	if err != nil {
		return PostResult{}, fmt.Errorf("claim idempotency key: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return s.replay(ctx, tx, req.IdempotencyKey, hash)
	}

	ids := req.accountIDs()
	rows, err := tx.Query(ctx, `
		SELECT id::text, currency, allow_negative, balance
		FROM accounts WHERE id = ANY($1::uuid[]) ORDER BY id FOR UPDATE`, ids)
	if err != nil {
		return PostResult{}, fmt.Errorf("lock accounts: %w", err)
	}
	type locked struct {
		currency      string
		allowNegative bool
		balance       int64
	}
	accounts := make(map[string]*locked, len(ids))
	for rows.Next() {
		var id string
		var l locked
		if err := rows.Scan(&id, &l.currency, &l.allowNegative, &l.balance); err != nil {
			rows.Close()
			return PostResult{}, fmt.Errorf("scan locked account: %w", err)
		}
		accounts[id] = &l
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return PostResult{}, fmt.Errorf("lock accounts: %w", err)
	}

	for _, e := range req.Entries {
		acc, ok := accounts[e.AccountID]
		if !ok {
			return PostResult{}, fmt.Errorf("%w: %s", ErrAccountNotFound, e.AccountID)
		}
		if acc.currency != e.Currency {
			return PostResult{}, fmt.Errorf("%w: account %s is %s, entry is %s",
				ErrCurrencyMismatch, e.AccountID, acc.currency, e.Currency)
		}
		next, overflow := addInt64(acc.balance, e.Amount)
		if overflow {
			return PostResult{}, fmt.Errorf("%w: balance overflow on %s", ErrValidation, e.AccountID)
		}
		acc.balance = next
	}
	for _, id := range ids {
		if acc := accounts[id]; !acc.allowNegative && acc.balance < 0 {
			return PostResult{}, fmt.Errorf("%w: account %s", ErrInsufficientFunds, id)
		}
	}

	var txn Transaction
	if err := tx.QueryRow(ctx, `
		INSERT INTO transactions (idempotency_key, description) VALUES ($1, $2)
		RETURNING id::text, description, created_at`, req.IdempotencyKey, req.Description,
	).Scan(&txn.ID, &txn.Description, &txn.CreatedAt); err != nil {
		return PostResult{}, fmt.Errorf("insert transaction: %w", err)
	}

	batch := &pgx.Batch{}
	for _, e := range req.Entries {
		batch.Queue(`INSERT INTO entries (transaction_id, account_id, amount, currency)
			VALUES ($1, $2, $3, $4) RETURNING id`, txn.ID, e.AccountID, e.Amount, e.Currency)
	}
	for _, id := range ids {
		batch.Queue(`UPDATE accounts SET balance = $2 WHERE id = $1`, id, accounts[id].balance)
	}
	batch.Queue(`UPDATE idempotency_keys SET transaction_id = $2 WHERE key = $1`, req.IdempotencyKey, txn.ID)
	br := tx.SendBatch(ctx, batch)
	for _, e := range req.Entries {
		var entryID int64
		if err := br.QueryRow().Scan(&entryID); err != nil {
			_ = br.Close()
			return PostResult{}, fmt.Errorf("insert entry: %w", err)
		}
		txn.Entries = append(txn.Entries, Entry{
			ID: entryID, TransactionID: txn.ID, AccountID: e.AccountID,
			Amount: e.Amount, Currency: e.Currency, CreatedAt: txn.CreatedAt,
		})
	}
	if err := br.Close(); err != nil {
		return PostResult{}, fmt.Errorf("update balances: %w", err)
	}

	payload, err := json.Marshal(txn)
	if err != nil {
		return PostResult{}, fmt.Errorf("marshal event: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO outbox (aggregate_id, event_type, payload) VALUES ($1, $2, $3)`,
		txn.ID, EventTransactionPosted, payload); err != nil {
		return PostResult{}, fmt.Errorf("insert outbox event: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return PostResult{}, fmt.Errorf("commit: %w", err)
	}
	return PostResult{Transaction: txn}, nil
}

func (s *Store) replay(ctx context.Context, tx pgx.Tx, key string, hash []byte) (PostResult, error) {
	var storedHash []byte
	var txnID *string
	if err := tx.QueryRow(ctx, `
		SELECT request_hash, transaction_id::text FROM idempotency_keys WHERE key = $1`, key,
	).Scan(&storedHash, &txnID); err != nil {
		return PostResult{}, fmt.Errorf("read idempotency key: %w", err)
	}
	if !bytes.Equal(storedHash, hash) {
		return PostResult{}, ErrIdempotencyConflict
	}
	if txnID == nil {
		// The winner committed the key without a transaction; Post never does
		// that, so treat it as corruption rather than guessing.
		return PostResult{}, fmt.Errorf("idempotency key %q has no transaction", key)
	}
	txn, err := loadTransaction(ctx, tx, *txnID)
	if err != nil {
		return PostResult{}, err
	}
	return PostResult{Transaction: txn, Replayed: true}, nil
}

func loadTransaction(ctx context.Context, q pgx.Tx, id string) (Transaction, error) {
	var txn Transaction
	if err := q.QueryRow(ctx, `SELECT id::text, description, created_at FROM transactions WHERE id = $1`, id).
		Scan(&txn.ID, &txn.Description, &txn.CreatedAt); err != nil {
		return Transaction{}, fmt.Errorf("load transaction %s: %w", id, err)
	}
	rows, err := q.Query(ctx, `
		SELECT e.id, e.transaction_id::text, e.account_id::text, e.amount, e.currency, $2::timestamptz
		FROM entries e WHERE e.transaction_id = $1 ORDER BY e.id`, id, txn.CreatedAt)
	if err != nil {
		return Transaction{}, fmt.Errorf("load entries %s: %w", id, err)
	}
	txn.Entries, err = pgx.CollectRows(rows, scanEntry)
	if err != nil {
		return Transaction{}, fmt.Errorf("scan entries %s: %w", id, err)
	}
	return txn, nil
}
