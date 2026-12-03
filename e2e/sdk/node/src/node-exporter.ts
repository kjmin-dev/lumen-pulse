// Usage: node src/node-exporter.ts <proto|json|proto-gzip|json-gzip|proto-zstd|json-zstd>
//
// Exports a 3-level trace and one span-correlated log with the official Node.js OTel SDK to
// $OTEL_EXPORTER_OTLP_ENDPOINT, then prints the span IDs as JSON on stdout for run.ts to verify.
//
// The official Node OTLP exporters only offer gzip, so the `*-zstd` modes assemble the same
// pipeline from its public parts (OTLPExporterBase + createOtlpNetworkExportDelegate with the
// official Protobuf/JSON serializers from @opentelemetry/otlp-transformer) and swap in a
// transport that zstd-compresses each serialized request and POSTs it with
// `Content-Encoding: zstd`.
import { zstdCompressSync } from 'node:zlib';
import { context, DiagLogLevel, diag, SpanKind, SpanStatusCode, trace } from '@opentelemetry/api';
import { SeverityNumber } from '@opentelemetry/api-logs';
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks';
import { type ExportResult, ExportResultCode, setGlobalErrorHandler } from '@opentelemetry/core';
import { OTLPLogExporter as JsonLogExporter } from '@opentelemetry/exporter-logs-otlp-http';
import { OTLPLogExporter as ProtoLogExporter } from '@opentelemetry/exporter-logs-otlp-proto';
import { OTLPTraceExporter as JsonTraceExporter } from '@opentelemetry/exporter-trace-otlp-http';
import { OTLPTraceExporter as ProtoTraceExporter } from '@opentelemetry/exporter-trace-otlp-proto';
import {
  CompressionAlgorithm,
  createOtlpNetworkExportDelegate,
  type ExportResponse,
  ExporterMetrics,
  getSharedConfigurationDefaults,
  type IExporterTransport,
  OTLPExporterBase,
  OTLPExporterError,
} from '@opentelemetry/otlp-exporter-base';
import {
  type IExporterMetricsHelper,
  type ISerializer,
  JsonLogsSerializer,
  JsonTraceSerializer,
  LogsExporterMetricsHelper,
  ProtobufLogsSerializer,
  ProtobufTraceSerializer,
  TraceExporterMetricsHelper,
} from '@opentelemetry/otlp-transformer';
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

const MODES = ['proto', 'json', 'proto-gzip', 'json-gzip', 'proto-zstd', 'json-zstd'] as const;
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

const endpoint = (process.env['OTEL_EXPORTER_OTLP_ENDPOINT'] ?? 'http://localhost:4318').replace(
  /\/+$/,
  '',
);
let zstdRequests = 0;

/** POSTs each serialized OTLP request zstd-compressed with `Content-Encoding: zstd`. */
function zstdTransport(url: string, contentType: string): IExporterTransport {
  return {
    async send(data: Uint8Array, timeoutMillis: number): Promise<ExportResponse> {
      const body = zstdCompressSync(data);
      zstdRequests += 1;
      console.error(
        `[zstd] ${new URL(url).pathname} ${data.byteLength} -> ${body.byteLength} bytes`,
      );
      try {
        const response = await fetch(url, {
          method: 'POST',
          headers: { 'Content-Type': contentType, 'Content-Encoding': 'zstd' },
          body,
          signal: AbortSignal.timeout(timeoutMillis),
        });
        const payload = new Uint8Array(await response.arrayBuffer());
        if (response.ok) return { status: 'success', data: payload };
        const text = new TextDecoder().decode(payload);
        return {
          status: 'failure',
          error: new OTLPExporterError(`HTTP ${response.status}`, response.status, text),
        };
      } catch (error) {
        return {
          status: 'failure',
          error: error instanceof Error ? error : new Error(String(error)),
        };
      }
    },
    shutdown: () => undefined,
  };
}

function zstdExporter<Internal, Response>(
  signal: 'traces' | 'logs',
  serializer: ISerializer<Internal, Response>,
  metricsHelper: IExporterMetricsHelper<Internal>,
  contentType: string,
): OTLPExporterBase<Internal> {
  const url = `${endpoint}/v1/${signal}`;
  const metrics = new ExporterMetrics<Internal>({
    componentType: `e2e_otlp_zstd_${signal}_exporter`,
    metricsHelper,
    url,
    meterProvider: undefined,
    responseAttributesFromError: () => ({}),
  });
  const delegate = createOtlpNetworkExportDelegate(
    getSharedConfigurationDefaults(),
    serializer,
    metrics,
    zstdTransport(url, contentType),
  );
  return new OTLPExporterBase(delegate);
}

function makeExporters(): { traceExporter: SpanExporter; logExporter: LogRecordExporter } {
  const json = mode.startsWith('json');
  if (mode.endsWith('-zstd')) {
    const contentType = json ? 'application/json' : 'application/x-protobuf';
    return {
      traceExporter: zstdExporter(
        'traces',
        json ? JsonTraceSerializer : ProtobufTraceSerializer,
        TraceExporterMetricsHelper,
        contentType,
      ),
      logExporter: zstdExporter(
        'logs',
        json ? JsonLogsSerializer : ProtobufLogsSerializer,
        LogsExporterMetricsHelper,
        contentType,
      ),
    };
  }
  const compression = mode.endsWith('-gzip')
    ? CompressionAlgorithm.GZIP
    : CompressionAlgorithm.NONE;
  return json
    ? {
        traceExporter: new JsonTraceExporter({ compression }),
        logExporter: new JsonLogExporter({ compression }),
      }
    : {
        traceExporter: new ProtoTraceExporter({ compression }),
        logExporter: new ProtoLogExporter({ compression }),
      };
}

const { traceExporter, logExporter } = makeExporters();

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

// Traces and logs each go out in at least one request through the zstd transport.
if (mode.endsWith('-zstd') && zstdRequests < 2) {
  failures.push(`zstd transport sent ${zstdRequests} request(s), expected at least 2`);
}

console.log(JSON.stringify({ service, expectLogs: 1, ...ids }));
if (failures.length > 0) {
  console.error(`EXPORT FAILURES:\n${failures.join('\n')}`);
  process.exit(1);
}
