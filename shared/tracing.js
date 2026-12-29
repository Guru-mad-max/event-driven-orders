import { DiagLogLevel, ROOT_CONTEXT, SpanKind, SpanStatusCode, defaultTextMapGetter, defaultTextMapSetter, diag, trace } from '@opentelemetry/api';
import { W3CTraceContextPropagator } from '@opentelemetry/core';
import { OTLPTraceExporter } from '@opentelemetry/exporter-trace-otlp-http';
import { resourceFromAttributes } from '@opentelemetry/resources';
import { BatchSpanProcessor, TracerProvider } from '@opentelemetry/sdk-trace';

export { SpanKind };
const propagator = new W3CTraceContextPropagator();

/**
 * The trace context is passed around explicitly instead of through a hidden global.
 * It travels between services as a `traceparent` header on every message.
 */
export function createTracing(service, otlpUrl, log) {
  // Without this, a broken trace exporter fails silently.
  const report = (message, ...details) => log.warn('Tracing problem', { detail: [message, ...details].map(String).join(' ') });
  const ignore = () => {};
  diag.setLogger({ error: report, warn: report, info: ignore, debug: ignore, verbose: ignore }, DiagLogLevel.WARN);

  const provider = new TracerProvider({
    resource: resourceFromAttributes({ 'service.name': service }),
    spanProcessors: otlpUrl
      ? [new BatchSpanProcessor({ exporter: new OTLPTraceExporter({ url: otlpUrl }), scheduledDelayMillis: 500 })]
      : [],
  });
  const tracer = provider.getTracer(service);

  return {
    extract: (headers) => propagator.extract(ROOT_CONTEXT, headers ?? {}, defaultTextMapGetter),
    inject(ctx) {
      const headers = {};
      propagator.inject(ctx, headers, defaultTextMapSetter);
      return headers;
    },
    traceId: (ctx) => trace.getSpanContext(ctx)?.traceId,
    async span(name, { parent = ROOT_CONTEXT, kind = SpanKind.INTERNAL, attributes = {} }, work) {
      const span = tracer.startSpan(name, { kind, attributes }, parent);
      try {
        return await work(trace.setSpan(parent, span), span);
      } catch (error) {
        span.recordException(error);
        span.setStatus({ code: SpanStatusCode.ERROR, message: error.message });
        throw error;
      } finally {
        span.end();
      }
    },
    shutdown: () => provider.shutdown(),
  };
}
