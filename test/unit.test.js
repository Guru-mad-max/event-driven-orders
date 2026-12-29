import assert from 'node:assert/strict';
import { test } from 'node:test';
import { buildEmail } from '../services/notification/email.js';
import { validateOrder } from '../services/order/validate.js';
import { PermanentError, createEvent, parseEvent } from '../shared/events.js';

const good = { customerEmail: 'asha@example.com', items: [{ sku: 'PEN-01', quantity: 2 }] };
const message = (value) => ({ content: Buffer.from(typeof value === 'string' ? value : JSON.stringify(value)) });

test('a valid order is cleaned of extra fields', () => {
  assert.deepEqual(validateOrder({ ...good, status: 'CONFIRMED', items: [{ sku: 'PEN-01', quantity: 2, price: 0 }] }), good);
});

for (const [name, body] of Object.entries({
  'no body': undefined,
  'bad email': { ...good, customerEmail: 'asha' },
  'line break in email': { ...good, customerEmail: 'a@example.com\nBcc: b@example.com' },
  'two recipients in email': { ...good, customerEmail: 'a@example.com,b@example.com' },
  'no items': { ...good, items: [] },
  'zero quantity': { ...good, items: [{ sku: 'PEN-01', quantity: 0 }] },
  'negative quantity': { ...good, items: [{ sku: 'PEN-01', quantity: -5 }] },
  'half a product': { ...good, items: [{ sku: 'PEN-01', quantity: 1.5 }] },
  'same product twice': { ...good, items: [good.items[0], good.items[0]] },
})) {
  test(`order refused: ${name}`, () => assert.throws(() => validateOrder(body), { status: 400 }));
}

test('events that can never work are permanent errors', () => {
  const event = createEvent('order.created', { orderId: crypto.randomUUID() });
  assert.deepEqual(parseEvent(message(event), ['order.created']), event);
  for (const bad of ['{oops', 'null', { ...event, id: 1 }, { ...event, type: 'other' }, { ...event, data: null }]) {
    assert.throws(() => parseEvent(message(bad), ['order.created']), PermanentError);
  }
});

test('a cancelled order email gives the reason', () => {
  const { subject, text } = buildEmail({ type: 'order.cancelled', data: { orderId: 'abcdefgh-1', items: good.items, reason: 'Only 1 left' } });
  assert.equal(subject, 'Order abcdefgh was cancelled');
  assert.match(text, /Only 1 left/);
});
