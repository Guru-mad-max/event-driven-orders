import { createHash, randomUUID } from 'node:crypto';
import { transaction } from '../../shared/db.js';
import { isUuid } from '../../shared/events.js';
import { handleOnce, saveEvent } from '../../shared/messaging.js';
import { startService } from '../../shared/service.js';
import { QUEUES } from '../../shared/topology.js';
import { SpanKind } from '../../shared/tracing.js';
import { validateOrder } from './validate.js';

const view = (row) => ({ id: row.id, status: row.status, reason: row.reason ?? undefined, customerEmail: row.customer_email, items: row.items, createdAt: row.created_at });

await startService('order-service', {
  schemaUrl: new URL('./schema.sql', import.meta.url),
  async setup({ app, pool, broker, tracing, log }) {
    app.post('/orders', async (req, res) => {
      const order = validateOrder(req.body);
      const key = req.get('Idempotency-Key') ?? null;
      if (key && key.length > 200) return res.status(400).json({ error: 'Idempotency-Key is too long' });
      const hash = createHash('sha256').update(JSON.stringify(order)).digest('hex');

      await tracing.span('POST /orders', { parent: tracing.extract(req.headers), kind: SpanKind.SERVER }, async (ctx, span) => {
        const created = await transaction(pool, async (tx) => {
          const { rows } = await tx.query(
            `INSERT INTO orders (id, customer_email, items, idempotency_key, request_hash) VALUES ($1, $2, $3, $4, $5)
             ON CONFLICT (idempotency_key) DO NOTHING RETURNING *`,
            [randomUUID(), order.customerEmail, JSON.stringify(order.items), key, hash],
          );
          if (rows[0]) await saveEvent(tx, 'order.created', { orderId: rows[0].id, items: order.items }, tracing.inject(ctx));
          return rows[0];
        });
        const traceId = tracing.traceId(ctx);

        if (created) {
          span.setAttribute('order.id', created.id);
          log.info('Order received', { orderId: created.id, traceId });
          // 202: accepted, but the final answer comes later. This is eventual consistency.
          return res.status(202).location(`/orders/${created.id}`).json({ ...view(created), traceId });
        }

        // The same key was used before: return the first order instead of making a second one.
        const { rows } = await pool.query('SELECT * FROM orders WHERE idempotency_key = $1', [key]);
        if (rows[0].request_hash !== hash) return res.status(409).json({ error: 'This Idempotency-Key was used for a different order' });
        return res.status(200).json(view(rows[0]));
      });
    });

    app.get('/orders/:id', async (req, res) => {
      const { rows } = isUuid(req.params.id) ? await pool.query('SELECT * FROM orders WHERE id = $1', [req.params.id]) : { rows: [] };
      if (!rows[0]) return res.status(404).json({ error: 'Order not found' });
      res.json(view(rows[0]));
    });

    await broker.consume(QUEUES.order, async (event, ctx) => {
      const reserved = event.type === 'inventory.reserved';
      const { duplicate } = await handleOnce(pool, event, async (tx) => {
        // Only a PENDING order can change, so a late or repeated answer cannot undo a decision.
        const { rows } = await tx.query(
          `UPDATE orders SET status = $2, reason = $3 WHERE id = $1 AND status = 'PENDING' RETURNING *`,
          [event.data.orderId, reserved ? 'CONFIRMED' : 'CANCELLED', reserved ? null : event.data.reason],
        );
        if (!rows[0]) return log.warn('No pending order for this event', { orderId: event.data.orderId });
        await saveEvent(
          tx,
          reserved ? 'order.confirmed' : 'order.cancelled',
          { orderId: rows[0].id, customerEmail: rows[0].customer_email, items: rows[0].items, reason: rows[0].reason },
          tracing.inject(ctx),
        );
      });
      log.info(duplicate ? 'Duplicate ignored' : 'Order updated', { orderId: event.data.orderId, type: event.type, traceId: tracing.traceId(ctx) });
    });
  },
});
