-- Claim rows let a flusher reserve undelivered outbox rows without holding a
-- transaction open across the S3 upload. archive_outbox stays append-only.

CREATE TABLE archive_claims (
    outbox_id     BIGINT PRIMARY KEY REFERENCES archive_outbox (id),
    claimed_by    TEXT NOT NULL,
    claimed_until TIMESTAMPTZ NOT NULL
);

CREATE INDEX archive_claims_claimed_until_idx ON archive_claims (claimed_until);
