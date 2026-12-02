export type WebVitalMetric = 'LCP' | 'INP' | 'CLS' | 'TTFB' | 'JS_ERROR';

export interface RumBeaconEvent {
  readonly timestampMs: number;
  readonly route: string;
  readonly metric: WebVitalMetric;
  readonly value: number;
  readonly errorMessage: string | null;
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

export class RumCollector {
  private readonly endpoint: string;
  private readonly maxBatchSize: number;
  private readonly transport: RumTransport;
  private queue: RumBeaconEvent[] = [];

  constructor(options: {
    readonly endpoint: string;
    readonly maxBatchSize?: number;
    readonly transport?: RumTransport;
  }) {
    this.endpoint = options.endpoint;
    this.maxBatchSize = options.maxBatchSize ?? 10;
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
