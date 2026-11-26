package ledger

import (
	"bytes"
	"errors"
	"math"
	"testing"
)

const (
	a = "00000000-0000-0000-0000-00000000000a"
	b = "00000000-0000-0000-0000-00000000000b"
	c = "00000000-0000-0000-0000-00000000000c"
)

func TestPostRequestValidate(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		req     PostRequest
		wantErr bool
	}{
		{"balanced transfer", req("k", e(a, -100, "USD"), e(b, 100, "USD")), false},
		{"three legs", req("k", e(a, -100, "USD"), e(b, 60, "USD"), e(c, 40, "USD")), false},
		{"two currencies each balanced", req("k", e(a, -5, "USD"), e(b, 5, "USD"), e(a, -7, "EUR"), e(c, 7, "EUR")), false},
		{"missing key", req("", e(a, -1, "USD"), e(b, 1, "USD")), true},
		{"single entry", req("k", e(a, 0, "USD")), true},
		{"unbalanced", req("k", e(a, -100, "USD"), e(b, 99, "USD")), true},
		{"balanced across currencies only", req("k", e(a, -100, "USD"), e(b, 100, "EUR")), true},
		{"zero amount", req("k", e(a, 0, "USD"), e(b, 0, "USD")), true},
		{"bad currency", req("k", e(a, -1, "usd"), e(b, 1, "usd")), true},
		{"bad account id", req("k", e("not-a-uuid", -1, "USD"), e(b, 1, "USD")), true},
		{"overflow", req("k", e(a, math.MaxInt64, "USD"), e(b, math.MaxInt64, "USD"), e(c, 2, "USD")), true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := tt.req.Validate()
			if (err != nil) != tt.wantErr {
				t.Fatalf("Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
			if err != nil && !errors.Is(err, ErrValidation) {
				t.Fatalf("error %v does not wrap ErrValidation", err)
			}
		})
	}
}

func TestHashIgnoresEntryOrderButNotContent(t *testing.T) {
	t.Parallel()
	base := req("k", e(a, -100, "USD"), e(b, 100, "USD"))
	tests := []struct {
		name  string
		other PostRequest
		same  bool
	}{
		{"reordered entries", req("k", e(b, 100, "USD"), e(a, -100, "USD")), true},
		{"different key", req("other", e(a, -100, "USD"), e(b, 100, "USD")), true},
		{"different amount", req("k", e(a, -101, "USD"), e(b, 101, "USD")), false},
		{"different account", req("k", e(a, -100, "USD"), e(c, 100, "USD")), false},
		{"different description", withDesc(base, "rent"), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := bytes.Equal(base.Hash(), tt.other.Hash()); got != tt.same {
				t.Fatalf("hash equal = %v, want %v", got, tt.same)
			}
		})
	}
}

func TestAccountIDsAreSortedAndUnique(t *testing.T) {
	t.Parallel()
	got := req("k", e(c, 1, "USD"), e(a, -2, "USD"), e(c, 1, "USD")).accountIDs()
	if len(got) != 2 || got[0] != a || got[1] != c {
		t.Fatalf("accountIDs() = %v", got)
	}
}

func TestNewAccountValidate(t *testing.T) {
	t.Parallel()
	tests := []struct {
		in      NewAccount
		wantErr bool
	}{
		{NewAccount{Name: "cash", Currency: "USD"}, false},
		{NewAccount{Name: "", Currency: "USD"}, true},
		{NewAccount{Name: "cash", Currency: "US"}, true},
	}
	for _, tt := range tests {
		if err := tt.in.Validate(); (err != nil) != tt.wantErr {
			t.Errorf("Validate(%+v) = %v, wantErr %v", tt.in, err, tt.wantErr)
		}
	}
}

func req(key string, entries ...EntryInput) PostRequest {
	return PostRequest{IdempotencyKey: key, Entries: entries}
}

func e(account string, amount int64, currency string) EntryInput {
	return EntryInput{AccountID: account, Amount: amount, Currency: currency}
}

func withDesc(r PostRequest, d string) PostRequest {
	r.Description = d
	return r
}
