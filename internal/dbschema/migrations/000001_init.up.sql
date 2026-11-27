-- Lab schema. audit_trail, price_ticks, position_ledger, archive_outbox,
-- and archive_deliveries are append-only. positions is the mutable running
-- projection used to compute the next ledger row.

CREATE TABLE audit_trail (
    id          BIGSERIAL PRIMARY KEY,
    event_id    TEXT NOT NULL UNIQUE,
    event_type  TEXT NOT NULL CHECK (event_type IN ('price_tick', 'trade_fill', 'position_update')),
    instrument  TEXT NOT NULL,
    account_id  TEXT,
    payload     JSONB NOT NULL,
    status      TEXT NOT NULL CHECK (status IN ('accepted')),
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX audit_trail_recorded_at_idx ON audit_trail (recorded_at);
CREATE INDEX audit_trail_instrument_idx ON audit_trail (instrument);

CREATE TABLE price_ticks (
    id          BIGSERIAL PRIMARY KEY,
    event_id    TEXT NOT NULL UNIQUE,
    instrument  TEXT NOT NULL,
    price       NUMERIC(30, 8) NOT NULL CHECK (price > 0),
    occurred_at TIMESTAMPTZ NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX price_ticks_instrument_idx ON price_ticks (instrument, occurred_at);

CREATE TABLE positions (
    account_id    TEXT NOT NULL,
    instrument    TEXT NOT NULL,
    quantity      NUMERIC(30, 8) NOT NULL,
    average_price NUMERIC(30, 8) NOT NULL,
    realized_pnl  NUMERIC(30, 8) NOT NULL,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (account_id, instrument)
);

CREATE TABLE position_ledger (
    id            BIGSERIAL PRIMARY KEY,
    event_id      TEXT NOT NULL UNIQUE,
    account_id    TEXT NOT NULL,
    instrument    TEXT NOT NULL,
    quantity      NUMERIC(30, 8) NOT NULL,
    average_price NUMERIC(30, 8) NOT NULL,
    realized_pnl  NUMERIC(30, 8) NOT NULL,
    recorded_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX position_ledger_account_idx ON position_ledger (account_id, instrument, id);

CREATE TABLE archive_outbox (
    id         BIGSERIAL PRIMARY KEY,
    event_id   TEXT NOT NULL UNIQUE,
    payload    JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE archive_deliveries (
    outbox_id    BIGINT PRIMARY KEY REFERENCES archive_outbox (id),
    object_key   TEXT NOT NULL,
    delivered_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
