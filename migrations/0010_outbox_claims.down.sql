DROP TABLE event_quarantine;
ALTER TABLE outbox DROP COLUMN claim_token, DROP COLUMN claim_until;
