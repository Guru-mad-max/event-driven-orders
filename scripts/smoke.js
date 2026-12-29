// Checks a running `docker compose up`: one order, its email and its trace.
import { setTimeout as sleep } from 'node:timers/promises';

const get = async (url) => { const res = await fetch(url); if (!res.ok) throw new Error(`${url} answered ${res.status}`); return res.json(); };
async function until(name, check) {
  let last;
  for (let i = 0; i < 60; i++) {
    try { last = await check(); if (last) { console.log(`ok   ${name}`); return last; } } catch (error) { last = error.message; }
    await sleep(500);
  }
  console.error(`FAIL ${name} (${last})`);
  process.exit(1);
}

const res = await fetch('http://localhost:3001/orders', {
  method: 'POST',
  headers: { 'Content-Type': 'application/json' },
  body: JSON.stringify({ customerEmail: 'asha@example.com', items: [{ sku: 'PEN-01', quantity: 1 }] }),
});
const order = await res.json();
console.log(`order ${order.id} is ${order.status}`);

await until('order is confirmed', async () => (await get(`http://localhost:3001/orders/${order.id}`)).status === 'CONFIRMED');
await until('email arrived in Mailpit', async () => (await get('http://localhost:8025/api/v1/messages')).messages.some((mail) => mail.Subject.includes(order.id.slice(0, 8))));
await until('trace covers three services', async () => {
  const { data } = await get(`http://localhost:16686/api/traces/${order.traceId}`);
  return new Set(Object.values(data[0].processes).map((process) => process.serviceName)).size === 3;
});
console.log(`See the trace: http://localhost:16686/trace/${order.traceId}`);
