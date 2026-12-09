export type WebVitalMetric = 'LCP' | 'INP' | 'CLS' | 'TTFB' | 'JS_ERROR';

export interface RumBeaconEvent {
  readonly timestampMs: number;
  readonly route: string;
  readonly metric: WebVitalMetric;
  readonly value: number;
  readonly errorMessage: string | null;
  readonly errorStack?: string | null | undefined;
  readonly traceId?: string | null | undefined;
  readonly release?: string | null | undefined;
  readonly service?: string | null | undefined;
}

export interface LatencyRollupBucket {
  readonly bucketStartMs: number;
  readonly service: string;
  readonly totalCount: number;
  readonly errorCount: number;
  readonly p50Ms: number;
  readonly p95Ms: number;
  readonly maxMs: number;
}

export interface SeriesPoint {
  readonly time: number;
  readonly value: number;
}

export interface RollupChartSeries {
  readonly p50Series: readonly SeriesPoint[];
  readonly p95Series: readonly SeriesPoint[];
  readonly volumeSeries: readonly SeriesPoint[];
}

/**
 * Generates a W3C Trace Context v00 `traceparent` header (`00-<traceId32>-<spanId16>-01`).
 */
export function createTraceparent(randomBytes?: (length: number) => Uint8Array): string {
  const fill =
    randomBytes ??
    ((len: number) => {
      const arr = new Uint8Array(len);
      crypto.getRandomValues(arr);
      return arr;
    });
  const trace = toHex(fill(16));
  const span = toHex(fill(8));
  return `00-${trace}-${span}-01`;
}

function toHex(bytes: Uint8Array): string {
  let out = '';
  for (const byte of bytes) {
    out += byte.toString(16).padStart(2, '0');
  }
  return out;
}

export interface RumTransport {
  send(endpoint: string, batch: readonly RumBeaconEvent[]): Promise<void> | void;
}

export interface RumCollectorOptions {
  readonly endpoint: string;
  readonly maxBatchSize?: number;
  readonly transport?: RumTransport;
  readonly release?: string;
  readonly service?: string;
  readonly route?: () => string;
}

export interface ExceptionContext {
  readonly route?: string;
  readonly traceId?: string;
  readonly flush?: boolean;
}

/** Minimal `EventTarget` subset accepted by {@link RumCollector.installErrorHandlers}. */
export interface ErrorEventTarget {
  addEventListener(type: string, listener: (event: unknown) => void): void;
  removeEventListener(type: string, listener: (event: unknown) => void): void;
}

export class RumCollector {
  private readonly endpoint: string;
  private readonly maxBatchSize: number;
  private readonly transport: RumTransport;
  private readonly release: string | undefined;
  private readonly service: string | undefined;
  private readonly getRoute: () => string;
  private queue: RumBeaconEvent[] = [];

  constructor(options: RumCollectorOptions) {
    this.endpoint = options.endpoint;
    this.maxBatchSize = options.maxBatchSize ?? 10;
    this.release = options.release;
    this.service = options.service;
    this.getRoute =
      options.route ?? (() => (typeof location !== 'undefined' ? location.pathname : '/'));
    this.transport =
      options.transport ??
      ({
        send: async (url, batch) => {
          const payload = JSON.stringify(batch);
          // sendBeacon posts the string as text/plain (no CORS preflight). It returns false when
          // the browser refuses to queue the payload, so fall back to a keepalive fetch.
          if (
            typeof navigator !== 'undefined' &&
            typeof navigator.sendBeacon === 'function' &&
            navigator.sendBeacon(url, payload)
          ) {
            return;
          }
          await fetch(url, {
            method: 'POST',
            headers: { 'content-type': 'application/json' },
            body: payload,
            keepalive: true,
          });
        },
      } satisfies RumTransport);
  }

  record(event: RumBeaconEvent): void {
    this.queue.push(event);
    if (this.queue.length >= this.maxBatchSize) {
      void this.flush();
    }
  }

  /**
   * Captures a thrown exception or rejected promise reason as a `JS_ERROR` beacon with its raw
   * stack trace so the server can symbolicate it locally against uploaded source maps.
   */
  captureException(error: unknown, context?: ExceptionContext): void {
    const { message, stack } = normalizeError(error);
    const beacon: RumBeaconEvent = {
      timestampMs: Date.now(),
      route: context?.route ?? this.getRoute(),
      metric: 'JS_ERROR',
      value: 1,
      errorMessage: message,
      ...(stack !== null ? { errorStack: stack } : {}),
      ...(context?.traceId ? { traceId: context.traceId } : {}),
      ...(this.release ? { release: this.release } : {}),
      ...(this.service ? { service: this.service } : {}),
    };
    this.record(beacon);
    if (context?.flush) {
      void this.flush();
    }
  }

  /**
   * Attaches `error` and `unhandledrejection` listeners on `target` (defaults to `globalThis`)
   * and flushes captured exceptions immediately. Returns a teardown function.
   */
  installErrorHandlers(target?: ErrorEventTarget): () => void {
    const host = (target ?? (globalThis as unknown as Partial<ErrorEventTarget>)) as
      | Partial<ErrorEventTarget>
      | undefined;
    if (
      !host ||
      typeof host.addEventListener !== 'function' ||
      typeof host.removeEventListener !== 'function'
    ) {
      return () => {};
    }
    const onError = (ev: unknown) => {
      const e = ev as {
        error?: unknown;
        message?: string;
        filename?: string;
        lineno?: number;
        colno?: number;
      };
      if (e.error !== undefined && e.error !== null) {
        this.captureException(e.error, { flush: true });
      } else {
        const msg = e.message || 'Unhandled error';
        const stack = e.filename
          ? `${msg}\n    at ${e.filename}:${e.lineno ?? 0}:${e.colno ?? 0}`
          : undefined;
        this.captureException(stack ? { message: msg, stack } : msg, { flush: true });
      }
    };
    const onRejection = (ev: unknown) => {
      const reason = (ev as { reason?: unknown }).reason;
      this.captureException(reason ?? 'Unhandled promise rejection', { flush: true });
    };
    host.addEventListener('error', onError);
    host.addEventListener('unhandledrejection', onRejection);
    return () => {
      host.removeEventListener?.('error', onError);
      host.removeEventListener?.('unhandledrejection', onRejection);
    };
  }

  async flush(): Promise<number> {
    if (this.queue.length === 0) return 0;
    const batch = this.queue;
    this.queue = [];
    await this.transport.send(this.endpoint, batch);
    return batch.length;
  }

  pendingCount(): number {
    return this.queue.length;
  }
}

function normalizeError(error: unknown): { message: string; stack: string | null } {
  if (error instanceof Error) {
    const head =
      error.name && !error.message.startsWith(error.name)
        ? `${error.name}: ${error.message}`
        : error.message || error.name;
    return { message: head, stack: error.stack ?? null };
  }
  if (typeof error === 'object' && error !== null) {
    const obj = error as { message?: unknown; stack?: unknown };
    const message = typeof obj.message === 'string' ? obj.message : String(error);
    const stack = typeof obj.stack === 'string' ? obj.stack : null;
    return { message, stack };
  }
  return { message: String(error), stack: null };
}

export interface SpanFilterSpec {
  readonly service: string | null;
  readonly status: string | null;
  readonly minDurationMs: number | null;
  readonly text: string | null;
}

/**
 * Client-side mirror of `lumen-pulse-query` for instant in-memory filtering of live-tail streams.
 */
export function parseFilterDsl(dsl: string): SpanFilterSpec {
  let service: string | null = null;
  let status: string | null = null;
  let minDurationMs: number | null = null;
  const terms: string[] = [];

  const filterHead = dsl.split('|')[0] ?? '';
  for (const rawToken of filterHead.trim().split(/\s+/)) {
    if (!rawToken) continue;
    if (rawToken.startsWith('service:')) {
      service = rawToken.slice('service:'.length) || null;
    } else if (rawToken.startsWith('status:')) {
      status = rawToken.slice('status:'.length) || null;
    } else if (rawToken.startsWith('duration:>')) {
      const numeric = rawToken.replace(/^duration:>=?/, '').replace(/ms$/, '');
      const parsed = Number(numeric);
      if (!Number.isNaN(parsed)) {
        minDurationMs = parsed;
      }
    } else {
      terms.push(rawToken.replaceAll('"', ''));
    }
  }

  return {
    service,
    status,
    minDurationMs,
    text: terms.length > 0 ? terms.join(' ').toLowerCase() : null,
  };
}

export function rollupsToLumenTicks(buckets: readonly LatencyRollupBucket[]): RollupChartSeries {
  const sorted = buckets.toSorted((a, b) => a.bucketStartMs - b.bucketStartMs);
  return {
    p50Series: sorted.map((b) => ({ time: b.bucketStartMs, value: b.p50Ms })),
    p95Series: sorted.map((b) => ({ time: b.bucketStartMs, value: b.p95Ms })),
    volumeSeries: sorted.map((b) => ({ time: b.bucketStartMs, value: b.totalCount })),
  };
}
