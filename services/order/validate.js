const EMAIL = /^[^\s@<>,;"]+@[^\s@<>,;"]+\.[^\s@<>,;"]+$/;
const SKU = /^[A-Z0-9-]{1,30}$/;

/** Returns a clean order, or throws an error that the API sends back as a 400. */
export function validateOrder(body) {
  const fail = (message) => { throw Object.assign(new Error(message), { status: 400 }); };

  const { customerEmail, items } = body ?? {};
  if (typeof customerEmail !== 'string' || customerEmail.length > 254 || !EMAIL.test(customerEmail)) fail('customerEmail must be a valid email address');
  if (!Array.isArray(items) || items.length < 1 || items.length > 20) fail('items must be a list of 1 to 20 products');

  const seen = new Set();
  const clean = items.map((item) => {
    if (typeof item?.sku !== 'string' || !SKU.test(item.sku)) fail('Each item needs a sku such as "PEN-01"');
    if (!Number.isInteger(item.quantity) || item.quantity < 1 || item.quantity > 1000) fail(`quantity for ${item.sku} must be a whole number from 1 to 1000`);
    if (seen.has(item.sku)) fail(`${item.sku} is listed twice`);
    seen.add(item.sku);
    return { sku: item.sku, quantity: item.quantity };
  });
  return { customerEmail, items: clean };
}
