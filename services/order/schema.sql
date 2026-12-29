CREATE TABLE IF NOT EXISTS orders (
  id              UUID PRIMARY KEY,
  customer_email  TEXT NOT NULL,
  items           JSONB NOT NULL,
  status          TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'CONFIRMED', 'CANCELLED')),
  reason          TEXT,
  idempotency_key TEXT UNIQUE,
  request_hash    TEXT NOT NULL,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
