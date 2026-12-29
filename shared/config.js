const number = (name, fallback) => {
  const value = Number(process.env[name] ?? fallback);
  if (!Number.isFinite(value) || value < 0) throw new Error(`${name} must be a positive number`);
  return value;
};

export const config = {
  rabbitUrl: process.env.RABBITMQ_URL ?? 'amqp://localhost:5672',
  databaseUrl: process.env.DATABASE_URL,
  port: number('PORT', 3000),
  // Lets several environments (such as test runs) share one RabbitMQ server.
  prefix: process.env.QUEUE_PREFIX ?? '',
  maxRetries: number('MAX_RETRIES', 3),
  retryDelayMs: number('RETRY_DELAY_MS', 5000),
  outboxPollMs: number('OUTBOX_POLL_MS', 200),
  // Demo only: makes a service slow enough to be killed halfway through a message.
  processingDelayMs: number('PROCESSING_DELAY_MS', 0),
  smtpUrl: process.env.SMTP_URL ?? 'smtp://localhost:1025',
  otlpUrl: process.env.OTLP_URL, // tracing is off when this is not set
};
