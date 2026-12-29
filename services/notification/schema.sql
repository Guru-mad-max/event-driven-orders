CREATE TABLE IF NOT EXISTS sent_emails (
  event_id  UUID PRIMARY KEY,
  order_id  UUID NOT NULL,
  subject   TEXT NOT NULL,
  sent_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
