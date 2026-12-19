ALTER TABLE outbox
    ADD COLUMN claim_token UUID,
    ADD COLUMN claim_until TIMESTAMPTZ;

CREATE TABLE event_quarantine (
    stream TEXT NOT NULL,
    sequence BIGINT NOT NULL,
    subject TEXT NOT NULL,
    payload BYTEA NOT NULL,
    reason TEXT NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (stream, sequence)
);
