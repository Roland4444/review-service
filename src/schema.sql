CREATE TABLE IF NOT EXISTS b24_app (
  singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
  app_code text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS reviews (
  id uuid PRIMARY KEY,
  job_id text NOT NULL,
  request_id text UNIQUE NOT NULL,
  source_revision bigint NOT NULL CHECK (source_revision > 0),
  document_type text NOT NULL CHECK (document_type IN ('invoice','contract','supplement','specification')),
  request_sha256 text NOT NULL,
  UNIQUE(job_id, source_revision),
  assigned_user_id bigint NOT NULL CHECK (assigned_user_id >= 0),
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

-- Backward-compatible migration: zero means unassigned/shared pool. Existing rows preserved.
ALTER TABLE reviews DROP CONSTRAINT IF EXISTS reviews_assigned_user_id_check;
ALTER TABLE reviews ADD CONSTRAINT reviews_assigned_user_id_check CHECK (assigned_user_id >= 0);
ALTER TABLE reviews ADD COLUMN IF NOT EXISTS title_suffix text NOT NULL DEFAULT '';
CREATE TABLE IF NOT EXISTS review_notifications (
 review_id uuid NOT NULL REFERENCES reviews(id),
 user_id bigint NOT NULL CHECK(user_id>0),
 state text NOT NULL DEFAULT 'PENDING' CHECK(state IN ('PENDING','SENT','FAILED')),
 attempts integer NOT NULL DEFAULT 0,
 next_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(review_id,user_id)
);

-- 0.3.1: same review UUID, immutable source request, editable effective type.
ALTER TABLE reviews ADD COLUMN IF NOT EXISTS selected_type text;
ALTER TABLE reviews ADD COLUMN IF NOT EXISTS reclass_event_id text;
ALTER TABLE reviews ADD COLUMN IF NOT EXISTS reclass_error text;
CREATE TABLE IF NOT EXISTS review_reclass_results (
  event_id text PRIMARY KEY REFERENCES review_outbox(event_id),
  request_id text NOT NULL REFERENCES reviews(request_id),
  payload_sha256 text NOT NULL,
  applied_at timestamptz NOT NULL DEFAULT now()
);

-- 0.3.2: no new CRM card for a confirmed exact-source existing contract.
ALTER TABLE reviews ADD COLUMN IF NOT EXISTS resolved_item_id bigint CHECK (resolved_item_id > 0);

-- 0.3.10: final outcome is separate from the delivery receipt. Existing data remains intact.
ALTER TABLE reviews ADD COLUMN IF NOT EXISTS final_payload_sha256 text;
ALTER TABLE reviews ADD COLUMN IF NOT EXISTS final_error text;
ALTER TABLE reviews ADD COLUMN IF NOT EXISTS finalized_at timestamptz;
ALTER TABLE reviews ADD COLUMN IF NOT EXISTS resolved_entity_type_id bigint;
ALTER TABLE reviews DROP CONSTRAINT IF EXISTS reviews_state_check;
ALTER TABLE reviews ADD CONSTRAINT reviews_state_check CHECK (state IN
 ('OPEN','SUBMITTED','ACKNOWLEDGED','RECLASSIFY_PENDING','DUPLICATE',
  'CREATED','EXISTING','NOT_DOCUMENT','VALIDATION_FAILED','REJECTED','RECONCILE','DRY_RUN'));

-- Notification activation epochs. First migration intentionally does not
-- backfill old review documents or mark unissued notifications as sent.
CREATE TABLE IF NOT EXISTS review_notification_users (
 user_id bigint PRIMARY KEY CHECK(user_id>0),
 active boolean NOT NULL DEFAULT true,
 active_since timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS review_notifications_pending
 ON review_notifications(next_at,review_id,user_id) WHERE state='PENDING';
