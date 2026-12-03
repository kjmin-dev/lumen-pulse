import type { LatencyRollupBucket } from '@lumen-pulse/web';

/** JSON values stored in span and log attribute maps. */
export type JsonValue =
  | string
  | number
  | boolean
  | null
  | readonly JsonValue[]
  | { readonly [key: string]: JsonValue };

export type Attributes = { readonly [key: string]: JsonValue };

/** `GET /api/spans` row (camelCase `SpanRecord` from `lumen-pulse-storage`). */
export interface SpanRecord {
  readonly traceId: string;
  readonly spanId: string;
  readonly parentSpanId: string | null;
  readonly service: string;
  readonly name: string;
  readonly status: string;
  readonly startedAtMs: number;
  /** Fractional milliseconds with microsecond precision. */
  readonly durationMs: number;
  readonly attributes: Attributes;
}

/** `GET /api/logs` row (camelCase `LogRecord` from `lumen-pulse-storage`). */
export interface LogRecord {
  readonly timestampMs: number;
  readonly service: string;
  readonly severity: string;
  readonly traceId: string | null;
  readonly body: string;
  readonly attributes: Attributes;
}

export interface TraceDetail {
  readonly traceId: string;
  readonly spans: readonly SpanRecord[];
  readonly logs: readonly LogRecord[];
}

export interface StoreStats {
  readonly spans: number;
  readonly logs: number;
  readonly rumEvents: number;
  /** Open `/api/tail` streams. */
  readonly tailSubscribers: number;
}

export class ApiError extends Error {
  readonly status: number;

  constructor(status: number, message: string) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/**
 * GETs a same-origin `/api/*` route (proxied to `lumen-pulse serve` by the Vite dev server)
 * and unwraps `{ "error": "..." }` bodies into {@link ApiError}s.
 */
async function getJson<T>(path: string, signal: AbortSignal): Promise<T> {
  let response: Response;
  try {
    response = await fetch(path, { signal, headers: { accept: 'application/json' } });
  } catch (error) {
    if (signal.aborted) throw error;
    throw new ApiError(0, 'Cannot reach lumen-pulse. Start it with `lumen-pulse serve`.');
  }
  const body: unknown = await response.json().catch(() => null);
  if (!response.ok) {
    const message =
      isRecord(body) && typeof body['error'] === 'string'
        ? body['error']
        : `HTTP ${response.status}`;
    throw new ApiError(response.status, message);
  }
  return body as T;
}

export function fetchSpans(dsl: string, signal: AbortSignal): Promise<readonly SpanRecord[]> {
  return getJson<{ spans: SpanRecord[] }>(
    `/api/spans?${new URLSearchParams({ q: dsl })}`,
    signal,
  ).then((r) => r.spans);
}

export function fetchLogs(dsl: string, signal: AbortSignal): Promise<readonly LogRecord[]> {
  return getJson<{ logs: LogRecord[] }>(
    `/api/logs?${new URLSearchParams({ q: dsl })}`,
    signal,
  ).then((r) => r.logs);
}

export function fetchTrace(traceId: string, signal: AbortSignal): Promise<TraceDetail> {
  return getJson<TraceDetail>(`/api/traces/${encodeURIComponent(traceId)}`, signal);
}

/**
 * Fetches 10s rollups since `sinceMs`. Without a service the server merges every service into
 * one exact series (`combined=true`), so bucket times are unique and chartable.
 */
export function fetchRollups(
  service: string | null,
  sinceMs: number,
  signal: AbortSignal,
): Promise<readonly LatencyRollupBucket[]> {
  const params = new URLSearchParams({ sinceMs: String(Math.floor(sinceMs)) });
  if (service) {
    params.set('service', service);
  } else {
    params.set('combined', 'true');
  }
  return getJson<{ buckets: LatencyRollupBucket[] }>(`/api/rollups?${params}`, signal).then(
    (r) => r.buckets,
  );
}

export function fetchStats(signal: AbortSignal): Promise<StoreStats> {
  return getJson<StoreStats>('/api/stats', signal);
}
