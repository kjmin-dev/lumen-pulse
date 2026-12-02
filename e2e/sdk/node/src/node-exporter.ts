// Usage: node src/node-exporter.ts <proto|json|proto-gzip|json-gzip>
//
// Exports a 3-level trace and one span-correlated log with the official Node.js OTel SDK to
// $OTEL_EXPORTER_OTLP_ENDPOINT, then prints the span IDs as JSON on stdout for run.ts to verify.
import { context, DiagLogLevel, diag, SpanKind, SpanStatusCode, trace } from '@opentelemetry/api';
import { SeverityNumber } from '@opentelemetry/api-logs';
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks';
import { type ExportResult, ExportResultCode, setGlobalErrorHandler } from '@opentelemetry/core';
import { OTLPLogExporter as JsonLogExporter } from '@opentelemetry/exporter-logs-otlp-http';
import { OTLPLogExporter as ProtoLogExporter } from '@opentelemetry/exporter-logs-otlp-proto';
import { OTLPTraceExporter as JsonTraceExporter } from '@opentelemetry/exporter-trace-otlp-http';
import { OTLPTraceExporter as ProtoTraceExporter } from '@opentelemetry/exporter-trace-otlp-proto';
import { CompressionAlgorithm } from '@opentelemetry/otlp-exporter-base';
import { resourceFromAttributes } from '@opentelemetry/resources';
import {
  BatchLogRecordProcessor,
  type LogRecordExporter,
  LoggerProvider,
  type ReadableLogRecord,
} from '@opentelemetry/sdk-logs';
import {
  BatchSpanProcessor,
  type ReadableSpan,
  type SpanExporter,
  TracerProvider,
} from '@opentelemetry/sdk-trace';

const MODES = ['proto', 'json', 'proto-gzip', 'json-gzip'] as const;
type Mode = (typeof MODES)[number];

function isMode(value: string): value is Mode {
  return (MODES as readonly string[]).includes(value);
}

const rawMode = process.argv[2] ?? 'proto';
if (!isMode(rawMode)) {
  console.error(`unknown mode ${rawMode}; expected one of ${MODES.join(', ')}`);
  process.exit(2);
}
const mode: Mode = rawMode;
const service = `e2e-node-${mode}`;
const failures: string[] = [];

diag.setLogger(
  {
    error: (...args: unknown[]) => {
      failures.push(`diag.error: ${args.join(' ')}`);
    },
    warn: (...args: unknown[]) => console.error('[diag.warn]', ...args),
    info: () => undefined,
    debug: () => undefined,
    verbose: () => undefined,
  },
  DiagLogLevel.WARN,
);
setGlobalErrorHandler((err) => {
  failures.push(`global error: ${String(err)}`);
});

function record(signal: string, count: number, result: ExportResult): void {
  console.error(`[${signal}] exported ${count} item(s): code=${result.code}`);
  if (result.code !== ExportResultCode.SUCCESS) {
    failures.push(`${signal}: ${String(result.error)}`);
  }
}

/** Forwards to the real exporter and records every non-success result. */
function checkedSpans(inner: SpanExporter): SpanExporter {
  return {
    export(spans: ReadableSpan[], done: (result: ExportResult) => void) {
      inner.export(spans, (result) => {
        record('traces', spans.length, result);
        done(result);
      });
    },
    shutdown: () => inner.shutdown(),
    forceFlush: () => inner.forceFlush?.() ?? Promise.resolve(),
  };
}

function checkedLogs(inner: LogRecordExporter): LogRecordExporter {
  return {
    export(logs: ReadableLogRecord[], done: (result: ExportResult) => void) {
      inner.export(logs, (result) => {
        record('logs', logs.length, result);
        done(result);
      });
    },
    shutdown: () => inner.shutdown(),
    forceFlush: () => inner.forceFlush?.() ?? Promise.resolve(),
  };
}

const compression = mode.endsWith('-gzip') ? CompressionAlgorithm.GZIP : CompressionAlgorithm.NONE;
const json = mode.startsWith('json');
const traceExporter = json
  ? new JsonTraceExporter({ compression })
  : new ProtoTraceExporter({ compression });
const logExporter = json
  ? new JsonLogExporter({ compression })
  : new ProtoLogExporter({ compression });

const resource = resourceFromAttributes({ 'service.name': service, 'service.version': '1.2.3' });
context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
const tracerProvider = new TracerProvider({
  resource,
  spanProcessors: [new BatchSpanProcessor({ exporter: checkedSpans(traceExporter) })],
});
trace.setGlobalTracerProvider(tracerProvider);
const loggerProvider = new LoggerProvider({
  resource,
  processors: [new BatchLogRecordProcessor({ exporter: checkedLogs(logExporter) })],
});

const tracer = tracerProvider.getTracer('sdk-e2e', '0.0.1');
const logger = loggerProvider.getLogger('sdk-e2e', '0.0.1');
const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));
const ids = { traceId: '', root: '', child: '', grandchild: '' };

await tracer.startActiveSpan(
  'GET /checkout',
  {
    kind: SpanKind.SERVER,
    attributes: {
      'http.request.method': 'GET',
      'http.response.status_code': 200,
      'e2e.flag': true,
      'e2e.ratio': 0.75,
      'e2e.tags': ['alpha', 'beta', 'gamma'],
    },
  },
  async (root) => {
    ids.root = root.spanContext().spanId;
    ids.traceId = root.spanContext().traceId;
    await sleep(15);
    await tracer.startActiveSpan(
      'call payments',
      {
        kind: SpanKind.CLIENT,
        attributes: {
          'peer.service': 'payments',
          'e2e.retries': 3,
          'e2e.cached': false,
          'e2e.latency_budget': 12.5,
        },
      },
      async (child) => {
        ids.child = child.spanContext().spanId;
        child.addEvent('retrying', { 'e2e.attempt': 2, 'e2e.reason': 'timeout' });
        logger.emit({
          severityNumber: SeverityNumber.WARN,
          severityText: 'WARN',
          body: `payment call slow (${service})`,
          attributes: { 'e2e.order_id': 'ord-42', 'e2e.amount': 19.99, 'e2e.items': 3 },
          context: context.active(),
        });
        await sleep(10);
        await tracer.startActiveSpan(
          'validate card',
          { kind: SpanKind.INTERNAL, attributes: { 'e2e.card_brand': 'visa' } },
          async (grandchild) => {
            ids.grandchild = grandchild.spanContext().spanId;
            await sleep(5);
            grandchild.setStatus({ code: SpanStatusCode.ERROR, message: 'card declined' });
            grandchild.end();
          },
        );
        child.end();
      },
    );
    root.end();
  },
);

await tracerProvider.forceFlush();
await loggerProvider.forceFlush();
await tracerProvider.shutdown();
await loggerProvider.shutdown();

console.log(JSON.stringify({ service, expectLogs: 1, ...ids }));
if (failures.length > 0) {
  console.error(`EXPORT FAILURES:\n${failures.join('\n')}`);
  process.exit(1);
}
