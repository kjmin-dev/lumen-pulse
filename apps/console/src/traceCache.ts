import { fetchTrace, type TraceDetail } from './api.js';

/** Traces kept for instant drill-down: heatmap exemplars are prefetched into this cache. */
const CAPACITY = 64;
const settled = new Map<string, TraceDetail>();
const pending = new Map<string, Promise<TraceDetail>>();

/** A cached trace (refreshing its recency), or undefined. */
export function cachedTrace(traceId: string): TraceDetail | undefined {
  const detail = settled.get(traceId);
  if (detail) {
    settled.delete(traceId);
    settled.set(traceId, detail);
  }
  return detail;
}

/**
 * Fetches a trace once and caches it (least recently used out past 64). Concurrent calls share
 * one request; failures are not cached, so a later call retries.
 */
export function loadTrace(traceId: string): Promise<TraceDetail> {
  const hit = cachedTrace(traceId);
  if (hit) return Promise.resolve(hit);
  const inFlight = pending.get(traceId);
  if (inFlight) return inFlight;
  const request = fetchTrace(traceId, new AbortController().signal)
    .then((detail) => {
      settled.set(traceId, detail);
      while (settled.size > CAPACITY) {
        const oldest = settled.keys().next().value;
        if (oldest === undefined) break;
        settled.delete(oldest);
      }
      return detail;
    })
    .finally(() => pending.delete(traceId));
  pending.set(traceId, request);
  return request;
}

/** Warms the cache; errors are ignored (opening the trace reports them). */
export function prefetchTrace(traceId: string): void {
  if (settled.has(traceId) || pending.has(traceId)) return;
  loadTrace(traceId).catch(() => undefined);
}

/** Empties the cache (tests). */
export function clearTraceCache(): void {
  settled.clear();
  pending.clear();
}
