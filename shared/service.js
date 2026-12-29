import express from 'express';
import { config } from './config.js';
import { connectBroker } from './broker.js';
import { connectDatabase } from './db.js';
import { createLogger } from './log.js';
import { startOutboxRelay } from './messaging.js';
import { createTracing } from './tracing.js';

/** Starts what every service needs and shuts it down in a safe order. */
export async function startService(name, { schemaUrl, setup }) {
  const log = createLogger(name);
  const tracing = createTracing(name, config.otlpUrl, log);
  const pool = await connectDatabase({ log, schemaUrl });
  const broker = await connectBroker({ log, tracing });

  const app = express();
  app.disable('x-powered-by');
  app.use(express.json({ limit: '20kb' }));
  app.get('/health', async (_req, res) => {
    await pool.query('SELECT 1');
    res.json({ service: name, status: 'ok' });
  });

  await setup({ app, pool, broker, tracing, log });

  app.use((_req, res) => res.status(404).json({ error: 'Not found' }));
  app.use((error, _req, res, _next) => {
    const status = error.status >= 400 && error.status < 500 ? error.status : 500;
    if (status === 500) log.error('Request failed', { error: error.message });
    res.status(status).json({ error: status === 500 ? 'Something went wrong' : error.message });
  });

  const stopRelay = startOutboxRelay({ pool, broker, tracing, log, pollMs: config.outboxPollMs });
  const server = app.listen(config.port, (error) => {
    if (error) throw error;
    log.info('Started', { port: config.port });
  });

  let stopping = false;
  const stop = async (signal) => {
    if (stopping) return;
    stopping = true;
    log.info('Stopping', { signal });
    setTimeout(() => process.exit(1), 10_000).unref();
    server.close();
    await broker.stopConsuming();
    await stopRelay();
    await broker.close();
    await pool.end();
    await tracing.shutdown().catch(() => {});
    process.exit(0);
  };
  process.on('SIGTERM', stop);
  process.on('SIGINT', stop);
}
