// One JSON object per line, so logs from all services can be searched by orderId or traceId.
export function createLogger(service) {
  const write = (level) => (message, fields = {}) =>
    console.log(JSON.stringify({ time: new Date().toISOString(), level, service, message, ...fields }));
  return { info: write('info'), warn: write('warn'), error: write('error') };
}
