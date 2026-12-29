import { config } from './config.js';

const queue = (name, events) => ({
  name: config.prefix + name,
  retry: `${config.prefix}${name}.retry`,
  dead: `${config.prefix}${name}.dead`,
  events,
});

export const EXCHANGE = `${config.prefix}events`;

// Each service owns one queue and lists the events it cares about.
export const QUEUES = {
  inventory: queue('inventory', ['order.created']),
  order: queue('order', ['inventory.reserved', 'inventory.rejected']),
  notification: queue('notification', ['order.confirmed', 'order.cancelled']),
};

/**
 * Every service declares the whole layout. Otherwise the order service could publish
 * before the inventory queue exists, and RabbitMQ would drop the event.
 */
export async function declareTopology(channel) {
  await channel.assertExchange(EXCHANGE, 'topic', { durable: true });

  for (const { name, retry, dead, events } of Object.values(QUEUES)) {
    await channel.assertQueue(dead, { durable: true, arguments: { 'x-queue-type': 'quorum' } });

    // Messages wait here until they expire, then go back to the main queue.
    await channel.assertQueue(retry, { durable: true, arguments: deadLetterTo(name) });

    // If a message keeps crashing the whole process, RabbitMQ itself gives up after 5 returns.
    await channel.assertQueue(name, { durable: true, arguments: { ...deadLetterTo(dead), 'x-delivery-limit': 5 } });

    for (const event of events) await channel.bindQueue(name, EXCHANGE, event);
  }
}

const deadLetterTo = (target) => ({
  'x-queue-type': 'quorum',
  'x-dead-letter-exchange': '', // the default exchange routes straight to the queue with this name
  'x-dead-letter-routing-key': target,
  'x-dead-letter-strategy': 'at-least-once',
  'x-overflow': 'reject-publish',
});
