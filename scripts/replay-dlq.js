// Moves messages from a dead letter queue back to its main queue, once the cause is fixed.
// Usage: npm run replay -- notification
import amqp from 'amqplib';
import { config } from '../shared/config.js';
import { QUEUES, declareTopology } from '../shared/topology.js';

const queue = QUEUES[process.argv[2]];
if (!queue) {
  console.error(`Usage: npm run replay -- <${Object.keys(QUEUES).join(' | ')}>`);
  process.exit(1);
}

const connection = await amqp.connect(config.rabbitUrl);
const channel = await connection.createConfirmChannel();
await declareTopology(channel);
const { messageCount } = await channel.checkQueue(queue.dead);

let moved = 0;
while (moved < messageCount) {
  const message = await channel.get(queue.dead);
  if (!message) break;
  const { 'x-attempt': _attempt, 'x-error': error, ...headers } = message.properties.headers ?? {};
  channel.sendToQueue(queue.name, message.content, { ...message.properties, expiration: undefined, persistent: true, headers });
  await channel.waitForConfirms();
  channel.ack(message);
  moved++;
  console.log(`Replayed ${message.properties.messageId} (failed with: ${error ?? 'unknown'})`);
}
console.log(`${moved} message(s) moved back to ${queue.name}`);
await channel.close();
await connection.close();
