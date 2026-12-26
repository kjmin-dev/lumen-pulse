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

/** The slowest span of one heatmap cell (`GET /api/heatmap`). */
export interface HeatmapExemplar {
  readonly column: number;
  /** Row index into the heatmap (`0..rows`). */
  readonly row: number;
  readonly traceId: string;
  readonly spanId: string;
  readonly service: string;
  readonly name: string;
  readonly status: string;
  readonly startedAtMs: number;
  readonly durationMs: number;
}

/**
 * `GET /api/heatmap`: span counts per time column × latency row. Row `r` covers durations
 * `[2^((rowMin + r) / rowsPerOctave), 2^((rowMin + r + 1) / rowsPerOctave))` µs.
 */
export interface LatencyHeatmap {
  readonly startMs: number;
  readonly columnMs: number;
  readonly columns: number;
  readonly rowsPerOctave: number;
  readonly rowMin: number;
  readonly rows: number;
  /** `columns * rows` counts, column after column, each from the fastest row up. */
  readonly counts: readonly number[];
  readonly total: number;
  /** Slowest span of the slowest non-empty cells of each column. */
  readonly exemplars: readonly HeatmapExemplar[];
}

/** A heatmap selection: `[fromMs, toMs)` × durations `[minUs, maxUs)`. */
export interface SpanBounds {
  readonly fromMs: number;
  readonly toMs: number;
  readonly minUs: number;
  readonly maxUs: number;
}

export interface SourceMapMeta {
  readonly id: number;
  readonly release: string;
  readonly urlPath: string;
  readonly debugId: string | null;
  readonly uploadedAtMs: number;
  readonly rawBytes: number;
}

export interface StoreStats {
  readonly spans: number;
  readonly logs: number;
  readonly rumEvents: number;
  readonly sourcemaps: number;
  /** Open `/api/tail` streams. */
  readonly tailSubscribers: number;
  readonly disk: DiskUsage;
  /** `null` when the server runs without `--backup-url`. */
  readonly backup: BackupStatus | null;
}

export interface DiskUsage {
  /** Database file and WAL. */
  readonly usedBytes: number;
  /** Part of `usedBytes` that is free for new telemetry. */
  readonly freeBytes: number;
  /** `--max-disk-gb` in bytes. */
  readonly maxBytes: number | null;
}

export interface BackupStatus {
  readonly lastSuccessMs: number | null;
  /** Why the last run failed, until one succeeds again. */
  readonly lastError: string | null;
  readonly segments: number;
  readonly uploadedBytes: number;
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

const unauthorizedListeners = new Set<() => void>();

/**
 * Calls `listener` whenever an `/api/*` request is refused with `401` (the server requires
 * `--read-token` and the session is missing or expired, e.g. after a restart). Returns the
 * unsubscribe function.
 */
export function onUnauthorized(listener: () => void): () => void {
  unauthorizedListeners.add(listener);
  return () => {
    unauthorizedListeners.delete(listener);
  };
}

async function requestJson<T>(
  path: string,
  init: RequestInit & { signal: AbortSignal },
): Promise<T> {
  let response: Response;
  try {
    response = await fetch(path, {
      ...init,
      headers: { accept: 'application/json', ...init.headers },
    });
  } catch (error) {
    if (init.signal.aborted) throw error;
    throw new ApiError(0, 'Cannot reach lumen-pulse. Start it with `lumen-pulse serve`.');
  }
  const body: unknown = await response.json().catch(() => null);
  if (!response.ok) {
    const message =
      isRecord(body) && typeof body['error'] === 'string'
        ? body['error']
        : `HTTP ${response.status}`;
    if (response.status === 401 && path !== '/api/session') {
      for (const listener of unauthorizedListeners) listener();
    }
    throw new ApiError(response.status, message);
  }
  return body as T;
}

/**
 * GETs a same-origin `/api/*` route (proxied to `lumen-pulse serve` by the Vite dev server)
 * and unwraps `{ "error": "..." }` bodies into {@link ApiError}s.
 */
function getJson<T>(path: string, signal: AbortSignal): Promise<T> {
  return requestJson<T>(path, { signal });
}

/** `GET /api/session`: whether the server needs a sign-in and whether this browser has one. */
export interface SessionStatus {
  readonly required: boolean;
  readonly authenticated: boolean;
}

export function fetchSession(signal: AbortSignal): Promise<SessionStatus> {
  return getJson<SessionStatus>('/api/session', signal);
}

/**
 * `POST /api/session`: exchanges the server's read token for an `HttpOnly` session cookie
 * (never readable by scripts, sent with every `/api/*` request including `EventSource`).
 */
export function signIn(token: string, signal: AbortSignal): Promise<SessionStatus> {
  return requestJson<SessionStatus>('/api/session', {
    method: 'POST',
    signal,
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ token }),
  });
}

export function fetchSpans(dsl: string, signal: AbortSignal): Promise<readonly SpanRecord[]> {
  return getJson<{ spans: SpanRecord[] }>(
    `/api/spans?${new URLSearchParams({ q: dsl })}`,
    signal,
  ).then((r) => r.spans);
}

/** Spans matching `dsl` inside a heatmap selection, slowest first. */
export function fetchSpansWithin(
  dsl: string,
  bounds: SpanBounds,
  signal: AbortSignal,
): Promise<readonly SpanRecord[]> {
  const params = new URLSearchParams({
    q: dsl,
    from: String(bounds.fromMs),
    to: String(bounds.toMs),
    minUs: String(bounds.minUs),
    maxUs: String(bounds.maxUs),
    sort: 'slowest',
  });
  return getJson<{ spans: SpanRecord[] }>(`/api/spans?${params}`, signal).then((r) => r.spans);
}

export function fetchHeatmap(
  dsl: string,
  fromMs: number,
  toMs: number,
  columns: number,
  signal: AbortSignal,
): Promise<LatencyHeatmap> {
  const params = new URLSearchParams({
    q: dsl,
    from: String(Math.floor(fromMs)),
    to: String(Math.ceil(toMs)),
    columns: String(columns),
  });
  return getJson<LatencyHeatmap>(`/api/heatmap?${params}`, signal);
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

export function fetchSourceMaps(signal: AbortSignal): Promise<readonly SourceMapMeta[]> {
  return getJson<{ sourcemaps: SourceMapMeta[] }>('/api/sourcemaps', signal).then(
    (r) => r.sourcemaps,
  );
}

export function uploadSourceMap(
  release: string,
  urlPath: string,
  mapText: string,
  signal: AbortSignal,
): Promise<SourceMapMeta> {
  const params = new URLSearchParams({ urlPath });
  if (release.trim()) {
    params.set('release', release.trim());
  }
  return requestJson<SourceMapMeta>(`/api/sourcemaps?${params}`, {
    method: 'POST',
    signal,
    headers: { 'content-type': 'application/json' },
    body: mapText,
  });
}

export function deleteSourceMap(id: number, signal: AbortSignal): Promise<void> {
  return requestJson<{ deleted: boolean }>(`/api/sourcemaps/${id}`, {
    method: 'DELETE',
    signal,
  }).then(() => undefined);
}
