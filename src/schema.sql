CREATE TABLE IF NOT EXISTS b24_install (
  singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
  member_id text NOT NULL,
  application_token text NOT NULL,
  access_token text NOT NULL,
  refresh_token text NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS reviews (
  id uuid PRIMARY KEY,
  job_id text NOT NULL,
  request_id text UNIQUE NOT NULL,
  source_revision bigint NOT NULL CHECK (source_revision > 0),
  document_type text NOT NULL CHECK (document_type IN ('invoice','contract','supplement','specification')),
  request_sha256 text NOT NULL,
  UNIQUE(job_id, source_revision),
  assigned_user_id bigint NOT NULL CHECK (assigned_user_id > 0),
  reason text NOT NULL,
  filename text NOT NULL,
  original bytea NOT NULL,
  original_sha256 text NOT NULL,
  initial_fields jsonb NOT NULL,
  corrected_fields jsonb,
  state text NOT NULL DEFAULT 'OPEN' CHECK (state IN ('OPEN','SUBMITTED','ACKNOWLEDGED')),
  version bigint NOT NULL DEFAULT 1,
  editor_user_id bigint,
  comment text,
  created_at timestamptz NOT NULL DEFAULT now(),
  submitted_at timestamptz,
  acknowledged_at timestamptz,
  notify_state text NOT NULL DEFAULT 'PENDING' CHECK (notify_state IN ('PENDING','SENT','FAILED')),
  notify_attempts integer NOT NULL DEFAULT 0,
  notify_next timestamptz NOT NULL DEFAULT now(),
  notify_error text
);
CREATE INDEX IF NOT EXISTS reviews_assignee ON reviews(assigned_user_id, state);
CREATE TABLE IF NOT EXISTS sessions (
  token_hash text PRIMARY KEY,
  user_id bigint NOT NULL,
  expires_at timestamptz NOT NULL
);

CREATE TABLE IF NOT EXISTS review_outbox (
 event_id text PRIMARY KEY,
 request_id text NOT NULL REFERENCES reviews(request_id),
 payload bytea NOT NULL,
 published_at timestamptz,
 received_at timestamptz,
 created_at timestamptz NOT NULL DEFAULT now()
);
