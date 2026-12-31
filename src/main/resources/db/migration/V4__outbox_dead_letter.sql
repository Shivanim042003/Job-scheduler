-- Lets the outbox carry dead-letter messages as well as new work.
ALTER TABLE outbox ADD COLUMN dead_letter BOOLEAN NOT NULL DEFAULT false;
