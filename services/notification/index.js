import nodemailer from 'nodemailer';
import { config } from '../../shared/config.js';
import { PermanentError } from '../../shared/events.js';
import { handleOnce } from '../../shared/messaging.js';
import { startService } from '../../shared/service.js';
import { QUEUES } from '../../shared/topology.js';
import { buildEmail } from './email.js';

const mailer = nodemailer.createTransport(config.smtpUrl, { from: 'Demo Shop <shop@example.com>' });

await startService('notification-service', {
  schemaUrl: new URL('./schema.sql', import.meta.url),
  async setup({ pool, broker, tracing, log }) {
    await broker.consume(QUEUES.notification, async (event, ctx) => {
      const { orderId, customerEmail } = event.data;
      if (typeof customerEmail !== 'string') throw new PermanentError('Event has no customerEmail');
      const { subject, text } = buildEmail(event);

      const { duplicate } = await handleOnce(pool, event, async (tx) => {
        await tx.query('INSERT INTO sent_emails (event_id, order_id, subject) VALUES ($1, $2, $3)', [event.id, orderId, subject]);
        // An email cannot be rolled back. If the process dies between this line and the commit,
        // the email is sent again. The fixed Message-ID helps mail systems spot the copy.
        await mailer.sendMail({ to: customerEmail, subject, text, messageId: `<${event.id}@demo-shop.example.com>` });
      });
      log.info(duplicate ? 'Duplicate ignored' : 'Email sent', { orderId, type: event.type, traceId: tracing.traceId(ctx) });
    });
  },
});
