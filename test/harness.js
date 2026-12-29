import { spawn } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import http from 'node:http';
import { setTimeout as sleep } from 'node:timers/promises';
import amqp from 'amqplib';
import pg from 'pg';
import { SMTPServer } from 'smtp-server';

const RABBIT = process.env.TEST_RABBITMQ_URL ?? 'amqp://localhost:5672';
const POSTGRES = process.env.TEST_POSTGRES_URL ?? 'postgres://postgres:postgres@localhost:5432/postgres';

export async function until(check, message, timeout = 15_000) {
  const end = Date.now() + timeout;
  for (;;) {
    const value = await check();
    if (value) return value;
    if (Date.now() > end) throw new Error(`Timed out waiting for: ${message}`);
    await sleep(50);
  }
}

/** Runs the real services as separate processes against a real RabbitMQ and PostgreSQL. */
export async function createWorld() {
  const run = `t${randomBytes(4).toString('hex')}`;
  const admin = new pg.Client(POSTGRES);
  await admin.connect();
  const names = ['order', 'inventory', 'notification'];
  const databaseUrl = (name) => Object.assign(new URL(POSTGRES), { pathname: `/${run}_${name}` }).href;
  for (const name of names) await admin.query(`CREATE DATABASE ${run}_${name}`);

  const emails = [];
  const mail = { down: false };
  const smtp = new SMTPServer({
    authOptional: true,
    disabledCommands: ['STARTTLS', 'AUTH'],
    onMailFrom: (_address, _session, done) => done(mail.down ? Object.assign(new Error('Mail server is down'), { responseCode: 451 }) : null),
    onData(stream, session, done) {
      let raw = '';
      stream.on('data', (chunk) => (raw += chunk)).on('end', () => {
        emails.push({ to: session.envelope.rcptTo[0].address, raw });
        done();
      });
    },
  });
  await new Promise((resolve) => smtp.listen(0, '127.0.0.1', resolve));

  const spans = [];
  const collector = http.createServer((req, res) => {
    let body = '';
    req.on('data', (chunk) => (body += chunk)).on('end', () => {
      for (const { resource, scopeSpans } of JSON.parse(body).resourceSpans) {
        const service = resource.attributes.find((item) => item.key === 'service.name').value.stringValue;
        for (const scope of scopeSpans) for (const span of scope.spans) spans.push({ service, ...span });
      }
      res.setHeader('Content-Type', 'application/json').end('{}');
    });
  });
  await new Promise((resolve) => collector.listen(0, '127.0.0.1', resolve));

  const base = 20_000 + Math.floor(Math.random() * 10_000);
  const url = (name) => `http://127.0.0.1:${base + names.indexOf(name)}`;
  const processes = new Map();
  const logs = [];

  async function start(name, env = {}) {
    const child = spawn(process.execPath, [`services/${name}/index.js`], {
      env: {
        ...process.env,
        PORT: base + names.indexOf(name),
        DATABASE_URL: databaseUrl(name),
        RABBITMQ_URL: RABBIT,
        QUEUE_PREFIX: `${run}.`,
        RETRY_DELAY_MS: 200,
        OUTBOX_POLL_MS: 50,
        SMTP_URL: `smtp://127.0.0.1:${smtp.server.address().port}`,
        OTLP_URL: `http://127.0.0.1:${collector.address().port}/v1/traces`,
        ...env,
      },
    });
    const exited = new Promise((resolve) => child.on('exit', (code, signal) => resolve({ code, signal })));
    child.stdout.setEncoding('utf8').on('data', (text) => logs.push(...text.trim().split('\n')));
    child.stderr.setEncoding('utf8').on('data', (text) => logs.push(`${name} stderr: ${text}`));
    processes.set(name, { child, exited });
    await until(() => fetch(`${url(name)}/health`).then((res) => res.ok, () => false), `${name} to start`);
  }
  async function stop(name, signal = 'SIGTERM') {
    const { child, exited } = processes.get(name);
    processes.delete(name);
    child.kill(signal);
    return exited;
  }

  const pools = Object.fromEntries(names.map((name) => [name, new pg.Pool({ connectionString: databaseUrl(name) })]));
  const connection = await amqp.connect(RABBIT);
  const channel = await connection.createConfirmChannel();

  const world = {
    run, emails, mail, spans, logs, start, stop, names,
    query: async (name, sql, values) => (await pools[name].query(sql, values)).rows,
    queueSize: async (name) => (await channel.checkQueue(`${run}.${name}`)).messageCount,
    async send(queueName, content, properties = {}) {
      channel.sendToQueue(`${run}.${queueName}`, Buffer.from(content), { persistent: true, ...properties });
      await channel.waitForConfirms();
    },
    async peek(queueName) {
      const message = await channel.get(`${run}.${queueName}`);
      if (message) channel.nack(message);
      return message;
    },
    async order(items, { headers = {}, customerEmail = 'asha@example.com' } = {}) {
      const res = await fetch(`${url('order')}/orders`, { method: 'POST', headers: { 'Content-Type': 'application/json', ...headers }, body: JSON.stringify({ customerEmail, items }) });
      return { httpStatus: res.status, ...(await res.json()) };
    },
    getOrder: async (id) => (await fetch(`${url('order')}/orders/${id}`)).json(),
    finished: (id, timeout) => until(async () => { const order = await world.getOrder(id); return order.status !== 'PENDING' && order; }, `order ${id} to finish`, timeout),
    stock: async (sku) => (await (await fetch(`${url('inventory')}/stock`)).json()).find((row) => row.sku === sku).available,
    emailsFor: (id) => emails.filter((email) => email.raw.includes(id.slice(0, 8))),
    /** Waits until every event is sent and every order has its email or is parked. */
    quiet: () => until(async () => {
      for (const name of ['order', 'inventory']) if ((await world.query(name, 'SELECT 1 FROM outbox WHERE published_at IS NULL LIMIT 1')).length) return false;
      const [{ count: orders }] = await world.query('order', 'SELECT count(*)::int FROM orders');
      const [{ count: sent }] = await world.query('notification', 'SELECT count(*)::int FROM sent_emails');
      return orders === sent + (await world.queueSize('notification.dead'));
    }, 'all work to finish', 30_000),
    replay: (name) => new Promise((resolve, reject) => {
      const child = spawn(process.execPath, ['scripts/replay-dlq.js', name], { env: { ...process.env, RABBITMQ_URL: RABBIT, QUEUE_PREFIX: `${run}.` }, stdio: 'ignore' });
      child.on('exit', (code) => (code === 0 ? resolve() : reject(new Error(`replay exited with ${code}`))));
    }),
    async destroy() {
      await Promise.all([...processes.keys()].map((name) => stop(name)));
      for (const name of names) for (const suffix of ['', '.retry', '.dead']) await channel.deleteQueue(`${run}.${name}${suffix}`);
      await channel.deleteExchange(`${run}.events`);
      await connection.close();
      await Promise.all(Object.values(pools).map((pool) => pool.end()));
      for (const name of names) await admin.query(`DROP DATABASE ${run}_${name} WITH (FORCE)`);
      await admin.end();
      await new Promise((resolve) => smtp.close(resolve));
      collector.closeAllConnections();
      collector.close();
    },
  };
  return world;
}
