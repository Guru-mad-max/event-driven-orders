import { setTimeout as sleep } from 'node:timers/promises';
import { config } from '../../shared/config.js';
import { PermanentError } from '../../shared/events.js';
import { handleOnce, saveEvent } from '../../shared/messaging.js';
import { startService } from '../../shared/service.js';
import { QUEUES } from '../../shared/topology.js';

/** Reserves every item or none. Returns the reason if the order cannot be filled. */
async function reserve(tx, orderId, items) {
  // Locking rows in a fixed order stops two orders from waiting on each other forever.
  const { rows } = await tx.query('SELECT sku, name, available FROM stock WHERE sku = ANY($1) ORDER BY sku FOR UPDATE', [items.map((item) => item.sku)]);
  const stock = new Map(rows.map((row) => [row.sku, row]));

  for (const { sku, quantity } of items) {
    const product = stock.get(sku);
    if (!product) return `We don't sell ${sku}`;
    if (product.available < quantity) return `Only ${product.available} of ${product.name} left`;
  }
  for (const { sku, quantity } of items) {
    await tx.query('UPDATE stock SET available = available - $2 WHERE sku = $1', [sku, quantity]);
    await tx.query('INSERT INTO reservations (order_id, sku, quantity) VALUES ($1, $2, $3)', [orderId, sku, quantity]);
  }
  return null;
}

await startService('inventory-service', {
  schemaUrl: new URL('./schema.sql', import.meta.url),
  async setup({ app, pool, broker, tracing, log }) {
    app.get('/stock', async (_req, res) => {
      const { rows } = await pool.query('SELECT sku, name, available FROM stock ORDER BY sku');
      res.json(rows);
    });

    await broker.consume(QUEUES.inventory, async (event, ctx) => {
      const { orderId, items } = event.data;
      const valid = Array.isArray(items) && items.length > 0 && items.every((item) => typeof item?.sku === 'string' && Number.isInteger(item.quantity) && item.quantity > 0);
      if (!valid) throw new PermanentError('order.created has no valid items');

      const { duplicate, result: reason } = await handleOnce(pool, event, async (tx) => {
        const problem = await reserve(tx, orderId, items);
        if (config.processingDelayMs) await sleep(config.processingDelayMs);
        await saveEvent(tx, problem ? 'inventory.rejected' : 'inventory.reserved', { orderId, ...(problem && { reason: problem }) }, tracing.inject(ctx));
        return problem;
      });
      log.info(duplicate ? 'Duplicate ignored' : reason ? 'Stock rejected' : 'Stock reserved', { orderId, reason: reason ?? undefined, traceId: tracing.traceId(ctx) });
    });
  },
});
