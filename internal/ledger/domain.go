// Package ledger implements a double-entry ledger: every transaction is a set of
// entries whose amounts sum to zero per currency, posted atomically.
package ledger

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"time"
)

var (
	ErrValidation          = errors.New("validation failed")
	ErrAccountNotFound     = errors.New("account not found")
	ErrInsufficientFunds   = errors.New("insufficient funds")
	ErrCurrencyMismatch    = errors.New("currency mismatch")
	ErrIdempotencyConflict = errors.New("idempotency key reused with a different request")
)

var (
	currencyRe = regexp.MustCompile(`^[A-Z]{3}$`)
	uuidRe     = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
)

// ValidID reports whether s is a lowercase canonical UUID.
func ValidID(s string) bool { return uuidRe.MatchString(s) }

// MaxEntries bounds the number of accounts locked by one transaction.
const MaxEntries = 50

type Account struct {
	ID            string    `json:"id"`
	Name          string    `json:"name"`
	Currency      string    `json:"currency"`
	AllowNegative bool      `json:"allow_negative"`
	Balance       int64     `json:"balance"`
	CreatedAt     time.Time `json:"created_at"`
}

type NewAccount struct {
	Name          string `json:"name"`
	Currency      string `json:"currency"`
	AllowNegative bool   `json:"allow_negative"`
}

func (n NewAccount) Validate() error {
	if n.Name == "" || len(n.Name) > 200 {
		return fmt.Errorf("%w: name must be 1-200 characters", ErrValidation)
	}
	if !currencyRe.MatchString(n.Currency) {
		return fmt.Errorf("%w: currency must be an ISO 4217 code like USD", ErrValidation)
	}
	return nil
}

// EntryInput is one leg of a transaction. Amount is in minor units (cents):
// positive credits the account balance, negative debits it.
type EntryInput struct {
	AccountID string `json:"account_id"`
	Amount    int64  `json:"amount"`
	Currency  string `json:"currency"`
}

type PostRequest struct {
	IdempotencyKey string       `json:"-"`
	Description    string       `json:"description"`
	Entries        []EntryInput `json:"entries"`
}

type Entry struct {
	ID            int64     `json:"id"`
	TransactionID string    `json:"transaction_id"`
	AccountID     string    `json:"account_id"`
	Amount        int64     `json:"amount"`
	Currency      string    `json:"currency"`
	CreatedAt     time.Time `json:"created_at"`
}

type Transaction struct {
	ID          string    `json:"id"`
	Description string    `json:"description"`
	Entries     []Entry   `json:"entries"`
	CreatedAt   time.Time `json:"created_at"`
}

// PostResult tells the caller whether this call created the transaction or
// replayed an earlier one with the same idempotency key.
type PostResult struct {
	Transaction Transaction
	Replayed    bool
}

// Validate checks the request shape and the double-entry invariant.
func (r PostRequest) Validate() error {
	if r.IdempotencyKey == "" || len(r.IdempotencyKey) > 255 {
		return fmt.Errorf("%w: idempotency key must be 1-255 characters", ErrValidation)
	}
	if len(r.Entries) < 2 || len(r.Entries) > MaxEntries {
		return fmt.Errorf("%w: a transaction needs 2-%d entries", ErrValidation, MaxEntries)
	}
	sums := map[string]int64{}
	for i, e := range r.Entries {
		if !ValidID(e.AccountID) {
			return fmt.Errorf("%w: entry %d has an invalid account_id", ErrValidation, i)
		}
		if e.Amount == 0 {
			return fmt.Errorf("%w: entry %d has a zero amount", ErrValidation, i)
		}
		if !currencyRe.MatchString(e.Currency) {
			return fmt.Errorf("%w: entry %d has an invalid currency", ErrValidation, i)
		}
		next, overflow := addInt64(sums[e.Currency], e.Amount)
		if overflow {
			return fmt.Errorf("%w: amounts overflow", ErrValidation)
		}
		sums[e.Currency] = next
	}
	for cur, sum := range sums {
		if sum != 0 {
			return fmt.Errorf("%w: entries in %s sum to %d, want 0", ErrValidation, cur, sum)
		}
	}
	return nil
}

// Hash is a canonical digest of the request body, used to detect idempotency
// key reuse with different content. Entry order does not change the hash.
func (r PostRequest) Hash() []byte {
	entries := append([]EntryInput(nil), r.Entries...)
	sort.Slice(entries, func(i, j int) bool {
		a, b := entries[i], entries[j]
		if a.AccountID != b.AccountID {
			return a.AccountID < b.AccountID
		}
		if a.Currency != b.Currency {
			return a.Currency < b.Currency
		}
		return a.Amount < b.Amount
	})
	h := sha256.New()
	writeField(h, r.Description)
	var buf [8]byte
	for _, e := range entries {
		writeField(h, e.AccountID)
		writeField(h, e.Currency)
		binary.BigEndian.PutUint64(buf[:], uint64(e.Amount))
		h.Write(buf[:])
	}
	return h.Sum(nil)
}

func writeField(h interface{ Write([]byte) (int, error) }, s string) {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(len(s)))
	_, _ = h.Write(buf[:])
	_, _ = h.Write([]byte(s))
}

func addInt64(a, b int64) (int64, bool) {
	c := a + b
	return c, (b > 0 && c < a) || (b < 0 && c > a)
}

// accountIDs returns the distinct account ids in ascending order. Locking rows
// in one global order is what keeps concurrent transfers free of deadlocks.
func (r PostRequest) accountIDs() []string {
	seen := map[string]struct{}{}
	ids := make([]string, 0, len(r.Entries))
	for _, e := range r.Entries {
		if _, ok := seen[e.AccountID]; !ok {
			seen[e.AccountID] = struct{}{}
			ids = append(ids, e.AccountID)
		}
	}
	sort.Strings(ids)
	return ids
}
