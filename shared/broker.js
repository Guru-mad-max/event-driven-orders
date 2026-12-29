import amqp from 'amqplib';
import { setTimeout as sleep } from 'node:timers/promises';
import { config } from './config.js';
import { PermanentError, parseEvent } from './events.js';
import { declareTopology } from './topology.js';
import { SpanKind } from './tracing.js';

export async function connectBroker({ log, tracing }) {
  const connection = await connectWithRetry(log);
  const channel = await connection.createConfirmChannel();
  await channel.prefetch(10);
  await declareTopology(channel);

  let closing = false;
  const inFlight = new Set();
  const consumerTags = [];

  // Restarting is simpler and safer than repairing a half-broken connection.
  // Nothing is lost: unsent events are in the outbox and unacknowledged messages return to the queue.
  const crash = (reason) => {
    if (closing) return;
    log.error('Lost RabbitMQ, exiting so the container restarts', { reason });
    process.exit(1);
  };
  connection.on('error', (error) => crash(error.message));
  connection.on('close', () => crash('connection closed'));
  channel.on('error', (error) => crash(error.message));
  channel.on('close', () => crash('channel closed'));

  // RabbitMQ confirms a message even when no queue wanted it, but returns it first.
  const returned = new Set();
  channel.on('return', (message) => returned.add(message.properties.messageId));

  /** Resolves only after RabbitMQ has safely stored the message. */
  const publish = (exchange, key, content, options) =>
    new Promise((resolve, reject) => {
      channel.publish(exchange, key, content, { persistent: true, mandatory: true, ...options }, (error) => {
        const unroutable = returned.delete(options.messageId);
        if (error) reject(error);
        else if (unroutable) reject(new Error(`No queue is bound for ${key}`));
        else resolve();
      });
    });

  async function handleMessage(queue, message, handler) {
    const headers = message.properties.headers ?? {};
    const attempt = headers['x-attempt'] ?? 1;
    const parent = tracing.extract(headers);
    const fields = { queue: queue.name, eventId: message.properties.messageId, attempt, traceId: tracing.traceId(parent) };

    try {
      await tracing.span(
        `process ${message.properties.type ?? 'unknown'}`,
        { parent, kind: SpanKind.CONSUMER, attributes: { 'messaging.system': 'rabbitmq', 'messaging.destination.name': queue.name, attempt } },
        (ctx) => handler(parseEvent(message, queue.events), ctx),
      );
    } catch (error) {
      const giveUp = error instanceof PermanentError || attempt > config.maxRetries;
      const target = giveUp ? queue.dead : queue.retry;
      log[giveUp ? 'error' : 'warn'](giveUp ? 'Message moved to dead letter queue' : 'Message failed, will retry', { ...fields, error: error.message });

      // Store the copy first and acknowledge second. A crash in between causes a duplicate, never a loss.
      await publish('', target, message.content, {
        messageId: message.properties.messageId,
        type: message.properties.type,
        contentType: message.properties.contentType,
        headers: { ...headers, 'x-attempt': attempt + 1, 'x-error': error.message.slice(0, 500) },
        ...(giveUp ? {} : { expiration: String(config.retryDelayMs) }),
      });
    }
    channel.ack(message);
  }

  return {
    publish,
    async consume(queue, handler) {
      const { consumerTag } = await channel.consume(queue.name, (message) => {
        if (!message) return crash('consumer cancelled by RabbitMQ');
        const job = handleMessage(queue, message, handler)
          .catch((error) => crash(error.message))
          .finally(() => inFlight.delete(job));
        inFlight.add(job);
      });
      consumerTags.push(consumerTag);
      log.info('Listening', { queue: queue.name, events: queue.events });
    },
    /** Stop taking new messages and finish the ones already started. */
    async stopConsuming() {
      await Promise.all(consumerTags.map((tag) => channel.cancel(tag)));
      await Promise.all(inFlight);
    },
    async close() {
      closing = true;
      await channel.close();
      await connection.close();
    },
  };
}

async function connectWithRetry(log, attempts = 30) {
  for (let attempt = 1; ; attempt++) {
    try {
      return await amqp.connect(config.rabbitUrl);
    } catch (error) {
      if (attempt >= attempts) throw error;
      log.warn('RabbitMQ is not ready, trying again', { attempt, error: error.message || error.code });
      await sleep(1000);
    }
  }
}
