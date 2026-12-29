// Needs RabbitMQ and PostgreSQL. Nothing is mocked except the mail server and trace collector.
import assert from 'node:assert/strict';
import { after, before, beforeEach, test } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';
import { createWorld, until } from './harness.js';

let world;
before(async () => {
  world = await createWorld();
  await Promise.all(world.names.map((name) => world.start(name)));
});
after(async () => {
  if (process.env.SHOW_LOGS) console.log(world.logs.join('\n'));
  await world.destroy();
});

// Each test starts with empty queues, so leftovers from one cannot affect the next.
beforeEach(() => { world.mail.down = false; return world.quiet(); });

test('an order is confirmed, stock drops and one email is sent', async () => {
  const before = await world.stock('PEN-01');
  const order = await world.order([{ sku: 'PEN-01', quantity: 2 }]);
  assert.equal(order.httpStatus, 202);
  const done = await world.finished(order.id);
  assert.equal(done.status, 'CONFIRMED');
  assert.equal(await world.stock('PEN-01'), before - 2);
  await until(() => world.emailsFor(order.id).length === 1, 'the email');
});

test('one trace follows the order through all three services', async () => {
  const order = await world.order([{ sku: 'PEN-01', quantity: 1 }]);
  const spans = await until(() => {
    const found = world.spans.filter((span) => span.traceId === order.traceId);
    return found.some((span) => span.name === 'process order.confirmed') && found.length >= 7 && found;
  }, 'the full trace');
  assert.deepEqual([...new Set(spans.map((span) => span.service))].sort(), ['inventory-service', 'notification-service', 'order-service']);
  const ids = new Set(spans.map((span) => span.spanId));
  assert.equal(spans.filter((span) => !ids.has(span.parentSpanId)).length, 1, 'every span except the first has a parent in the same trace');
});

test('an order is cancelled as a whole when one product runs out', async () => {
  const pens = await world.stock('PEN-01');
  const order = await world.order([{ sku: 'PEN-01', quantity: 1 }, { sku: 'BAG-01', quantity: 999 }]);
  const done = await world.finished(order.id);
  assert.equal(done.status, 'CANCELLED');
  assert.match(done.reason, /Only \d+ of School bag left/);
  assert.equal(await world.stock('PEN-01'), pens, 'the pen was not taken');
  await until(() => world.emailsFor(order.id)[0]?.raw.includes('cancelled'), 'the cancellation email');
});

test('sending the same request twice creates one order', async () => {
  const headers = { 'Idempotency-Key': 'click-1' };
  const items = [{ sku: 'BOOK-01', quantity: 1 }];
  const answers = await Promise.all([1, 2, 3, 4, 5].map(() => world.order(items, { headers })));
  assert.equal(new Set(answers.map((answer) => answer.id)).size, 1);
  const different = await world.order([{ sku: 'BOOK-01', quantity: 9 }], { headers });
  assert.equal(different.httpStatus, 409);
});

test('the same event delivered five times changes stock once', async () => {
  const order = await world.order([{ sku: 'BOOK-01', quantity: 3 }]);
  await until(() => world.emailsFor(order.id).length === 1, 'the first email');
  const stock = await world.stock('BOOK-01');
  const [{ event }] = await world.query('order', `SELECT event FROM outbox WHERE event->'data'->>'orderId' = $1 AND event->>'type' = 'order.created'`, [order.id]);
  for (let i = 0; i < 5; i++) await world.send('inventory', JSON.stringify(event), { messageId: event.id, type: event.type });
  await until(() => world.logs.filter((line) => line.includes('Duplicate ignored') && line.includes(order.id)).length === 5, 'the copies to be ignored');
  assert.equal(await world.stock('BOOK-01'), stock);
  assert.equal(world.emailsFor(order.id).length, 1);
});

test('fifty orders at once never oversell', async () => {
  const before = await world.stock('BAG-01');
  const orders = await Promise.all(Array.from({ length: 50 }, () => world.order([{ sku: 'BAG-01', quantity: 1 }])));
  const done = await Promise.all(orders.map((order) => world.finished(order.id, 30_000)));
  assert.equal(done.filter((order) => order.status === 'CONFIRMED').length, before);
  assert.equal(await world.stock('BAG-01'), 0);
});

test('a broken message goes straight to the dead letter queue and does not block others', async () => {
  await world.send('inventory', '{not json', { messageId: 'broken-1' });
  await until(async () => (await world.queueSize('inventory.dead')) === 1, 'the dead letter');
  assert.match((await world.peek('inventory.dead')).properties.headers['x-error'], /not valid JSON/);
  const order = await world.order([{ sku: 'PEN-01', quantity: 1 }]);
  assert.equal((await world.finished(order.id)).status, 'CONFIRMED');
});

test('a failing email is retried three times, parked, and sent after a replay', async () => {
  world.mail.down = true;
  const order = await world.order([{ sku: 'PEN-01', quantity: 1 }]);
  assert.equal((await world.finished(order.id)).status, 'CONFIRMED', 'the order does not wait for the email');
  await until(async () => (await world.queueSize('notification.dead')) === 1, 'the email to be parked');
  const { eventId } = JSON.parse(world.logs.findLast((line) => line.includes('dead letter') && line.includes('notification')));
  assert.equal(world.logs.filter((line) => line.includes('will retry') && line.includes(eventId)).length, 3);
  assert.equal(world.emailsFor(order.id).length, 0);

  world.mail.down = false;
  await world.replay('notification');
  await until(() => world.emailsFor(order.id).length === 1, 'the replayed email');
  assert.equal(await world.queueSize('notification.dead'), 0);
});

test('killing inventory halfway through an order loses nothing', async () => {
  const before = await world.stock('PEN-01');
  await world.stop('inventory');
  await world.start('inventory', { PROCESSING_DELAY_MS: 60_000 });
  const order = await world.order([{ sku: 'PEN-01', quantity: 4 }]);
  // Wait until the stock change is made but not committed, then pull the plug.
  await until(async () => (await world.query('inventory', `SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND state = 'idle in transaction'`)).length > 0, 'inventory to be mid-order');
  assert.equal((await world.stop('inventory', 'SIGKILL')).signal, 'SIGKILL');
  assert.equal((await world.getOrder(order.id)).status, 'PENDING');

  await world.start('inventory');
  assert.equal((await world.finished(order.id)).status, 'CONFIRMED');
  assert.equal(await world.stock('PEN-01'), before - 4, 'stock dropped exactly once');
});

test('orders are accepted while other services are down and finish later', async () => {
  await Promise.all([world.stop('inventory'), world.stop('notification')]);
  const order = await world.order([{ sku: 'PEN-01', quantity: 1 }]);
  await sleep(300);
  assert.equal((await world.getOrder(order.id)).status, 'PENDING');
  await Promise.all([world.start('inventory'), world.start('notification')]);
  assert.equal((await world.finished(order.id)).status, 'CONFIRMED');
  await until(() => world.emailsFor(order.id).length === 1, 'the email');
});

test('a message that keeps crashing the service is parked by RabbitMQ', async () => {
  await world.stop('inventory');
  const order = await world.order([{ sku: 'PEN-01', quantity: 1 }]);
  const crashes = await (async () => {
    for (let count = 1; count <= 8; count++) {
      await world.start('inventory', { PROCESSING_DELAY_MS: 60_000 });
      const state = await until(async () => {
        if ((await world.queueSize('inventory.dead')) === 2) return 'parked'; // one is left from the broken message test
        return (await world.query('inventory', `SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND state = 'idle in transaction'`)).length > 0 && 'busy';
      }, 'the message to arrive or be parked');
      if (state === 'parked') return count - 1;
      await world.stop('inventory', 'SIGKILL');
    }
  })();
  assert.equal(crashes, 6, 'the first try plus five returns');
  assert.equal((await world.getOrder(order.id)).status, 'PENDING');

  await world.stop('inventory');
  await world.start('inventory');
  await world.replay('inventory');
  assert.equal((await world.finished(order.id)).status, 'CONFIRMED', 'a replay completes the order');
});

test('a service stops cleanly when asked', async () => {
  assert.deepEqual(await world.stop('order'), { code: 0, signal: null });
  await world.start('order');
});
