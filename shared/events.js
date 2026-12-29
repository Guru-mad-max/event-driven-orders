import { randomUUID } from 'node:crypto';

/** An error that trying again cannot fix, so the message goes straight to the dead letter queue. */
export class PermanentError extends Error {}

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
export const isUuid = (value) => typeof value === 'string' && UUID.test(value);

export const createEvent = (type, data) => ({ id: randomUUID(), type, occurredAt: new Date().toISOString(), data });

export function parseEvent(message, acceptedTypes) {
  let event;
  try {
    event = JSON.parse(message.content.toString());
  } catch {
    throw new PermanentError('Message is not valid JSON');
  }
  if (!isUuid(event?.id)) throw new PermanentError('Event has no valid id');
  if (!acceptedTypes.includes(event.type)) throw new PermanentError(`Unexpected event type: ${event.type}`);
  if (!isUuid(event.data?.orderId)) throw new PermanentError('Event has no valid orderId');
  return event;
}
