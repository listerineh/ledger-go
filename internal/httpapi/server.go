// Package httpapi exposes the ledger over JSON/HTTP using the stdlib router.
package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/listerineh/ledger-go/internal/ledger"
)

// Ledger is the subset of *ledger.Store the handlers need.
type Ledger interface {
	CreateAccount(ctx context.Context, in ledger.NewAccount) (ledger.Account, error)
	GetAccount(ctx context.Context, id string) (ledger.Account, error)
	ListEntries(ctx context.Context, accountID string, limit int) ([]ledger.Entry, error)
	Post(ctx context.Context, req ledger.PostRequest) (ledger.PostResult, error)
}

type HealthChecker func(ctx context.Context) error

const maxBody = 1 << 20

func New(l Ledger, health HealthChecker, logger *slog.Logger) http.Handler {
	h := &handlers{ledger: l, health: health, logger: logger}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", h.healthz)
	mux.HandleFunc("POST /accounts", h.createAccount)
	mux.HandleFunc("GET /accounts/{id}", h.getAccount)
	mux.HandleFunc("GET /accounts/{id}/entries", h.listEntries)
	mux.HandleFunc("POST /transactions", h.postTransaction)
	return mux
}

type handlers struct {
	ledger Ledger
	health HealthChecker
	logger *slog.Logger
}

func (h *handlers) healthz(w http.ResponseWriter, r *http.Request) {
	if err := h.health(r.Context()); err != nil {
		h.writeError(w, r, http.StatusServiceUnavailable, "database unavailable", err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *handlers) createAccount(w http.ResponseWriter, r *http.Request) {
	var in ledger.NewAccount
	if !h.decode(w, r, &in) {
		return
	}
	acc, err := h.ledger.CreateAccount(r.Context(), in)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, acc)
}

func (h *handlers) getAccount(w http.ResponseWriter, r *http.Request) {
	acc, err := h.ledger.GetAccount(r.Context(), r.PathValue("id"))
	if err != nil {
		h.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, acc)
}

func (h *handlers) listEntries(w http.ResponseWriter, r *http.Request) {
	limit := 50
	if raw := r.URL.Query().Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 500 {
			h.writeError(w, r, http.StatusBadRequest, "limit must be an integer between 1 and 500", nil)
			return
		}
		limit = n
	}
	entries, err := h.ledger.ListEntries(r.Context(), r.PathValue("id"), limit)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"entries": entries})
}

func (h *handlers) postTransaction(w http.ResponseWriter, r *http.Request) {
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		h.writeError(w, r, http.StatusBadRequest, "Idempotency-Key header is required", nil)
		return
	}
	var req ledger.PostRequest
	if !h.decode(w, r, &req) {
		return
	}
	req.IdempotencyKey = key
	res, err := h.ledger.Post(r.Context(), req)
	if err != nil {
		h.fail(w, r, err)
		return
	}
	status := http.StatusCreated
	if res.Replayed {
		w.Header().Set("Idempotent-Replayed", "true")
		status = http.StatusOK
	}
	writeJSON(w, status, res.Transaction)
}

func (h *handlers) decode(w http.ResponseWriter, r *http.Request, dst any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		h.writeError(w, r, http.StatusBadRequest, "invalid JSON body: "+err.Error(), nil)
		return false
	}
	return true
}

func (h *handlers) fail(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, ledger.ErrValidation), errors.Is(err, ledger.ErrCurrencyMismatch):
		h.writeError(w, r, http.StatusUnprocessableEntity, err.Error(), nil)
	case errors.Is(err, ledger.ErrAccountNotFound):
		h.writeError(w, r, http.StatusNotFound, err.Error(), nil)
	case errors.Is(err, ledger.ErrInsufficientFunds):
		h.writeError(w, r, http.StatusConflict, err.Error(), nil)
	case errors.Is(err, ledger.ErrIdempotencyConflict):
		h.writeError(w, r, http.StatusUnprocessableEntity, err.Error(), nil)
	default:
		h.writeError(w, r, http.StatusInternalServerError, "internal error", err)
	}
}

func (h *handlers) writeError(w http.ResponseWriter, r *http.Request, status int, msg string, cause error) {
	if cause != nil {
		h.logger.ErrorContext(r.Context(), "request failed", "method", r.Method, "path", r.URL.Path, "err", cause)
	}
	writeJSON(w, status, map[string]string{"error": msg})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
