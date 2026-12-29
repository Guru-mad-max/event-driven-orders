import { readFile } from 'node:fs/promises';
import { setTimeout as sleep } from 'node:timers/promises';
import pg from 'pg';
import { config } from './config.js';

// Shared by every service: the outbox (events to send) and the inbox (events already handled).
const MESSAGING_TABLES = `
  CREATE TABLE IF NOT EXISTS outbox (
    position     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event        JSONB NOT NULL,
    headers      JSONB NOT NULL,
    published_at TIMESTAMPTZ
  );
  CREATE INDEX IF NOT EXISTS outbox_unpublished ON outbox (position) WHERE published_at IS NULL;
  CREATE TABLE IF NOT EXISTS inbox (
    event_id     UUID PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
  );`;

export async function connectDatabase({ log, schemaUrl }) {
  if (!config.databaseUrl) throw new Error('DATABASE_URL is required');
  const pool = new pg.Pool({ connectionString: config.databaseUrl });
  pool.on('error', (error) => log.error('Idle database connection failed', { error: error.message }));

  for (let attempt = 1; ; attempt++) {
    try {
      await pool.query('SELECT 1');
      break;
    } catch (error) {
      if (attempt >= 30) throw error;
      log.warn('Database is not ready, trying again', { attempt, error: error.message || error.code });
      await sleep(1000);
    }
  }

  const schema = await readFile(schemaUrl, 'utf8');
  await transaction(pool, async (tx) => {
    // Stops two copies of a service from creating the tables at the same moment.
    await tx.query('SELECT pg_advisory_xact_lock(1)');
    await tx.query(MESSAGING_TABLES);
    await tx.query(schema);
  });
  return pool;
}

export async function transaction(pool, work) {
  const client = await pool.connect();
  let broken;
  try {
    await client.query('BEGIN');
    const result = await work(client);
    await client.query('COMMIT');
    return result;
  } catch (error) {
    await client.query('ROLLBACK').catch((rollbackError) => { broken = rollbackError; });
    throw error;
  } finally {
    client.release(broken);
  }
}
