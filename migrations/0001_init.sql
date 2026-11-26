CREATE TABLE accounts (
    id             uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name           text        NOT NULL,
    currency       char(3)     NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    allow_negative boolean     NOT NULL DEFAULT false,
    balance        bigint      NOT NULL DEFAULT 0,
    created_at     timestamptz NOT NULL DEFAULT now(),
    CHECK (allow_negative OR balance >= 0)
);

CREATE TABLE transactions (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key text        NOT NULL UNIQUE,
    description     text        NOT NULL DEFAULT '',
    created_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE entries (
    id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    transaction_id uuid    NOT NULL REFERENCES transactions (id),
    account_id     uuid    NOT NULL REFERENCES accounts (id),
    amount         bigint  NOT NULL CHECK (amount <> 0),
    currency       char(3) NOT NULL
);
CREATE INDEX entries_account_id_idx ON entries (account_id, id DESC);
CREATE INDEX entries_transaction_id_idx ON entries (transaction_id);

-- One row per Idempotency-Key. request_hash detects reuse of a key with a different body.
CREATE TABLE idempotency_keys (
    key            text PRIMARY KEY,
    request_hash   bytea       NOT NULL,
    transaction_id uuid REFERENCES transactions (id),
    created_at     timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE outbox (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    aggregate_id uuid        NOT NULL,
    event_type   text        NOT NULL,
    payload      jsonb       NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);
CREATE INDEX outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;
