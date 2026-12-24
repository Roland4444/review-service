CREATE TABLE IF NOT EXISTS review_create_retries (
    event_id text PRIMARY KEY REFERENCES review_outbox(event_id),
    review_id uuid NOT NULL REFERENCES reviews(id),
    requested_by bigint NOT NULL CHECK (requested_by > 0),
    previous_error text NOT NULL,
    result_sha256 text,
    result_status text,
    result_error text,
    requested_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz
);
CREATE UNIQUE INDEX IF NOT EXISTS review_create_retries_pending
    ON review_create_retries(review_id) WHERE result_sha256 IS NULL;

ALTER TABLE review_create_retries
    ADD COLUMN IF NOT EXISTS force_create boolean NOT NULL DEFAULT false;
