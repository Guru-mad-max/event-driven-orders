CREATE TABLE IF NOT EXISTS stock (
  sku       TEXT PRIMARY KEY,
  name      TEXT NOT NULL,
  available INTEGER NOT NULL CHECK (available >= 0)
);
CREATE TABLE IF NOT EXISTS reservations (
  order_id UUID NOT NULL,
  sku      TEXT NOT NULL REFERENCES stock (sku),
  quantity INTEGER NOT NULL CHECK (quantity > 0),
  PRIMARY KEY (order_id, sku)
);
INSERT INTO stock (sku, name, available) VALUES
  ('PEN-01', 'Blue pen', 100),
  ('BOOK-01', 'Notebook', 50),
  ('BAG-01', 'School bag', 5)
ON CONFLICT DO NOTHING;
