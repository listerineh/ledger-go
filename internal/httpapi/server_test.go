package httpapi

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/listerineh/ledger-go/internal/ledger"
)

type fakeLedger struct {
	postErr  error
	replayed bool
	gotKey   string
}

func (f *fakeLedger) CreateAccount(_ context.Context, in ledger.NewAccount) (ledger.Account, error) {
	if err := in.Validate(); err != nil {
		return ledger.Account{}, err
	}
	return ledger.Account{ID: "id", Name: in.Name, Currency: in.Currency}, nil
}

func (f *fakeLedger) GetAccount(_ context.Context, id string) (ledger.Account, error) {
	if id != "known" {
		return ledger.Account{}, ledger.ErrAccountNotFound
	}
	return ledger.Account{ID: id}, nil
}

func (f *fakeLedger) ListEntries(_ context.Context, id string, _ int) ([]ledger.Entry, error) {
	_, err := f.GetAccount(context.Background(), id)
	return nil, err
}

func (f *fakeLedger) Post(_ context.Context, req ledger.PostRequest) (ledger.PostResult, error) {
	f.gotKey = req.IdempotencyKey
	if f.postErr != nil {
		return ledger.PostResult{}, f.postErr
	}
	return ledger.PostResult{Transaction: ledger.Transaction{ID: "t1"}, Replayed: f.replayed}, nil
}

const transferBody = `{"entries":[{"account_id":"a","amount":-1,"currency":"USD"},{"account_id":"b","amount":1,"currency":"USD"}]}`

func TestRoutes(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		method     string
		path       string
		key        string
		body       string
		ledger     *fakeLedger
		healthErr  error
		wantStatus int
		wantBody   string
		wantReplay bool
	}{
		{name: "health ok", method: "GET", path: "/healthz", wantStatus: 200, wantBody: `"ok"`},
		{name: "health down", method: "GET", path: "/healthz", healthErr: errors.New("down"), wantStatus: 503},
		{name: "create account", method: "POST", path: "/accounts", body: `{"name":"cash","currency":"USD"}`, wantStatus: 201},
		{name: "create account invalid", method: "POST", path: "/accounts", body: `{"name":"","currency":"USD"}`, wantStatus: 422},
		{name: "unknown field", method: "POST", path: "/accounts", body: `{"name":"x","currency":"USD","extra":1}`, wantStatus: 400},
		{name: "get account", method: "GET", path: "/accounts/known", wantStatus: 200},
		{name: "get missing account", method: "GET", path: "/accounts/nope", wantStatus: 404},
		{name: "entries bad limit", method: "GET", path: "/accounts/known/entries?limit=0", wantStatus: 400},
		{name: "post needs key", method: "POST", path: "/transactions", body: transferBody, wantStatus: 400, wantBody: "Idempotency-Key"},
		{name: "post created", method: "POST", path: "/transactions", key: "k1", body: transferBody, wantStatus: 201},
		{name: "post replayed", method: "POST", path: "/transactions", key: "k1", body: transferBody, ledger: &fakeLedger{replayed: true}, wantStatus: 200, wantReplay: true},
		{name: "insufficient funds", method: "POST", path: "/transactions", key: "k", body: transferBody, ledger: &fakeLedger{postErr: fmt.Errorf("x: %w", ledger.ErrInsufficientFunds)}, wantStatus: 409},
		{name: "key reuse", method: "POST", path: "/transactions", key: "k", body: transferBody, ledger: &fakeLedger{postErr: ledger.ErrIdempotencyConflict}, wantStatus: 422},
		{name: "internal error hidden", method: "POST", path: "/transactions", key: "k", body: transferBody, ledger: &fakeLedger{postErr: errors.New("pg: secret detail")}, wantStatus: 500, wantBody: "internal error"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			fl := tt.ledger
			if fl == nil {
				fl = &fakeLedger{}
			}
			h := New(fl, func(context.Context) error { return tt.healthErr }, slog.New(slog.NewTextHandler(io.Discard, nil)))
			req := httptest.NewRequest(tt.method, tt.path, strings.NewReader(tt.body))
			if tt.key != "" {
				req.Header.Set("Idempotency-Key", tt.key)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != tt.wantStatus {
				t.Fatalf("status = %d, want %d; body %s", rec.Code, tt.wantStatus, rec.Body)
			}
			if tt.wantBody != "" && !strings.Contains(rec.Body.String(), tt.wantBody) {
				t.Fatalf("body %q does not contain %q", rec.Body, tt.wantBody)
			}
			if got := rec.Header().Get("Idempotent-Replayed") == "true"; got != tt.wantReplay {
				t.Fatalf("Idempotent-Replayed = %v, want %v", got, tt.wantReplay)
			}
			if tt.key != "" && fl.gotKey != tt.key {
				t.Fatalf("ledger got key %q, want %q", fl.gotKey, tt.key)
			}
			if rec.Code == http.StatusInternalServerError && strings.Contains(rec.Body.String(), "secret") {
				t.Fatal("internal error details leaked to the client")
			}
		})
	}
}
