import type { LogRecord, SpanRecord } from './api.js';

/** One record received from `GET /api/tail`, with a client-side sequence key. */
export type TailEntry =
  | { readonly kind: 'span'; readonly key: string; readonly span: SpanRecord }
  | { readonly kind: 'log'; readonly key: string; readonly log: LogRecord };

/** Most recent entries kept in the live-tail panel. */
export const TAIL_CAPACITY = 200;

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isSpan(value: Record<string, unknown>): boolean {
  return (
    typeof value['traceId'] === 'string' &&
    typeof value['spanId'] === 'string' &&
    typeof value['service'] === 'string' &&
    typeof value['name'] === 'string' &&
    typeof value['status'] === 'string' &&
    typeof value['startedAtMs'] === 'number' &&
    typeof value['durationMs'] === 'number' &&
    isRecord(value['attributes'])
  );
}

function isLog(value: Record<string, unknown>): boolean {
  return (
    typeof value['timestampMs'] === 'number' &&
    typeof value['service'] === 'string' &&
    typeof value['severity'] === 'string' &&
    typeof value['body'] === 'string' &&
    (value['traceId'] === null || typeof value['traceId'] === 'string') &&
    isRecord(value['attributes'])
  );
}

function parseJson(data: string): Record<string, unknown> | null {
  try {
    const value: unknown = JSON.parse(data);
    return isRecord(value) ? value : null;
  } catch {
    return null;
  }
}

/**
 * Parses one SSE frame (`event: span|log`) into an entry; returns `null` for malformed
 * payloads so one bad frame cannot break the panel.
 */
export function parseTailEvent(event: string, data: string, key: string): TailEntry | null {
  const value = parseJson(data);
  if (!value) return null;
  if (event === 'span' && isSpan(value)) {
    return { kind: 'span', key, span: value as unknown as SpanRecord };
  }
  if (event === 'log' && isLog(value)) {
    return { kind: 'log', key, log: value as unknown as LogRecord };
  }
  return null;
}

/** `event: lagged` payload: how many records the server skipped for this slow subscriber. */
export function parseLagged(data: string): number {
  const dropped = parseJson(data)?.['dropped'];
  return typeof dropped === 'number' && Number.isFinite(dropped) && dropped > 0 ? dropped : 0;
}

/**
 * Prepends `incoming` (oldest first, as received) to `current` (newest first), keeping at most
 * `capacity` entries.
 */
export function prependCapped(
  current: readonly TailEntry[],
  incoming: readonly TailEntry[],
  capacity: number = TAIL_CAPACITY,
): readonly TailEntry[] {
  if (incoming.length === 0) return current;
  const newest = incoming.toReversed();
  if (newest.length >= capacity) return newest.slice(0, capacity);
  return [...newest, ...current.slice(0, capacity - newest.length)];
}

/** `/api/tail` URL for a DSL query (same-origin; proxied to `lumen-pulse serve` in dev). */
export function tailUrl(query: string): string {
  return `/api/tail?${new URLSearchParams({ q: query })}`;
}
