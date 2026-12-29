import { transaction } from './db.js';
import { createEvent } from './events.js';
import { EXCHANGE } from './topology.js';
import { SpanKind } from './tracing.js';

/**
 * Transactional outbox: the event is saved in the same transaction as the business change,
 * so either both happen or neither does. The relay below sends it afterwards.
 */
export async function saveEvent(tx, type, data, headers) {
  const event = createEvent(type, data);
  await tx.query('INSERT INTO outbox (event, headers) VALUES ($1, $2)', [event, headers]);
  return event;
}

/**
 * Idempotent consumer: remembers the event id in the same transaction as the work.
 * A second copy of the event finds the id already there and does nothing.
 */
export function handleOnce(pool, event, work) {
  return transaction(pool, async (tx) => {
    const { rowCount } = await tx.query('INSERT INTO inbox (event_id) VALUES ($1) ON CONFLICT DO NOTHING', [event.id]);
    if (rowCount === 0) return { duplicate: true };
    return { duplicate: false, result: await work(tx) };
  });
}

export function startOutboxRelay({ pool, broker, tracing, log, pollMs }) {
  let stopped = false;
  let timer;
  let running = Promise.resolve();

  const sendBatch = () =>
    transaction(pool, async (tx) => {
      // SKIP LOCKED lets several copies of the service share the work.
      const { rows } = await tx.query(
        'SELECT position, event, headers FROM outbox WHERE published_at IS NULL ORDER BY position LIMIT 50 FOR UPDATE SKIP LOCKED',
      );
      for (const { position, event, headers } of rows) {
        await tracing.span(`publish ${event.type}`, { parent: tracing.extract(headers), kind: SpanKind.PRODUCER }, (ctx) =>
          broker.publish(EXCHANGE, event.type, Buffer.from(JSON.stringify(event)), {
            messageId: event.id,
            type: event.type,
            contentType: 'application/json',
            headers: tracing.inject(ctx),
          }),
        );
        await tx.query('UPDATE outbox SET published_at = now() WHERE position = $1', [position]);
        log.info('Event published', { eventId: event.id, type: event.type, orderId: event.data.orderId });
      }
      return rows.length;
    });

  const loop = async () => {
    let sent = 0;
    try {
      sent = await sendBatch();
    } catch (error) {
      log.error('Outbox relay failed, will try again', { error: error.message });
    }
    if (!stopped) timer = setTimeout(() => { running = loop(); }, sent === 50 ? 0 : pollMs);
  };
  running = loop();

  return async function stop() {
    stopped = true;
    clearTimeout(timer);
    await running;
  };
}
