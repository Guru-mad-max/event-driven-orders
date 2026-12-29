export function buildEmail({ type, data }) {
  const lines = (data.items ?? []).map((item) => `- ${item.quantity} x ${item.sku}`).join('\n');
  const number = data.orderId.slice(0, 8);
  return type === 'order.confirmed'
    ? { subject: `Order ${number} is confirmed`, text: `Good news, your order is confirmed.\n\n${lines}\n` }
    : { subject: `Order ${number} was cancelled`, text: `Sorry, we couldn't complete your order.\nReason: ${data.reason ?? 'not given'}\n\n${lines}\n` };
}
