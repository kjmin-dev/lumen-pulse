import type { LogRecord, SpanRecord } from './api.js';

export interface WaterfallRow {
  readonly span: SpanRecord;
  /** Nesting depth: 0 for roots (and orphans whose parent was not received). */
  readonly depth: number;
  /** Start offset from the trace start, in milliseconds. */
  readonly offsetMs: number;
  /** Exact duration in milliseconds, from `otel.duration_ns` when the span came from OTLP. */
  readonly durationMs: number;
  /** Bar position and width as fractions (0..1) of the trace span. */
  readonly left: number;
  readonly width: number;
  /** True when the span names a parent that is not part of this trace response. */
  readonly orphan: boolean;
}

export interface Waterfall {
  readonly rows: readonly WaterfallRow[];
  readonly startMs: number;
  readonly totalMs: number;
}

function byStart(a: SpanRecord, b: SpanRecord): number {
  return a.startedAtMs - b.startedAtMs || a.spanId.localeCompare(b.spanId);
}

/** Exact span duration in ms, preferring nanosecond precision from OTLP ingestion. */
export function spanDurationMs(span: SpanRecord): number {
  const ns = span.attributes['otel.duration_ns'];
  return typeof ns === 'number' && Number.isFinite(ns) && ns >= 0 ? ns / 1e6 : span.durationMs;
}

/**
 * Orders a trace's spans depth-first (children by start time) and lays them out on a shared
 * time axis. Cycles and duplicate span IDs cannot hang the walk: every span is emitted once.
 */
export function buildWaterfall(spans: readonly SpanRecord[]): Waterfall {
  if (spans.length === 0) return { rows: [], startMs: 0, totalMs: 0 };

  const byId = new Map<string, SpanRecord>();
  for (const span of spans) byId.set(span.spanId, span);

  const children = new Map<string, SpanRecord[]>();
  const roots: SpanRecord[] = [];
  for (const span of byId.values()) {
    const parent = span.parentSpanId;
    if (parent !== null && parent !== span.spanId && byId.has(parent)) {
      const siblings = children.get(parent);
      if (siblings) siblings.push(span);
      else children.set(parent, [span]);
    } else {
      roots.push(span);
    }
  }
  const startMs = Math.min(...spans.map((s) => s.startedAtMs));
  const endMs = Math.max(...spans.map((s) => s.startedAtMs + spanDurationMs(s)));
  const totalMs = Math.max(endMs - startMs, 0);
  // Layout scale only: a trace whose spans all have zero duration still gets visible bars.
  const scaleMs = totalMs > 0 ? totalMs : 1;

  const rows: WaterfallRow[] = [];
  const visited = new Set<string>();
  const visit = (span: SpanRecord, depth: number) => {
    if (visited.has(span.spanId)) return;
    visited.add(span.spanId);
    const durationMs = spanDurationMs(span);
    const offsetMs = span.startedAtMs - startMs;
    rows.push({
      span,
      depth,
      offsetMs,
      durationMs,
      left: offsetMs / scaleMs,
      width: Math.max(durationMs / scaleMs, 0.004),
      orphan: span.parentSpanId !== null && depth === 0,
    });
    for (const child of (children.get(span.spanId) ?? []).toSorted(byStart)) {
      visit(child, depth + 1);
    }
  };
  for (const root of roots.toSorted(byStart)) visit(root, 0);
  // Spans only reachable through a parent cycle have no root; emit them flat.
  for (const span of [...byId.values()].toSorted(byStart)) visit(span, 0);

  return { rows, startMs, totalMs };
}

export function formatDuration(ms: number): string {
  if (ms < 0) return `-${formatDuration(-ms)}`;
  if (ms === 0) return '0 ms';
  if (ms < 1) return `${(ms * 1000).toFixed(0)} µs`;
  if (ms < 1000) return `${ms < 10 ? ms.toFixed(1) : ms.toFixed(0)} ms`;
  return `${(ms / 1000).toFixed(2)} s`;
}

/** Signed offset from the trace start, e.g. `+12 ms` or `-400 µs` for logs emitted earlier. */
export function formatOffset(ms: number): string {
  return ms < 0 ? formatDuration(ms) : `+${formatDuration(ms)}`;
}

const SEVERITY_CLASSES: Readonly<Record<string, string>> = {
  FATAL: 'text-rose-300',
  ERROR: 'text-rose-400',
  WARN: 'text-amber-300',
  WARNING: 'text-amber-300',
  INFO: 'text-sky-300',
};

/** Tailwind text color for a log severity. */
export function severityClass(severity: string): string {
  return SEVERITY_CLASSES[severity] ?? 'text-zinc-400';
}

/**
 * Pairs items with React keys derived from their content, suffixing repeats (`k`, `k#1`, ...)
 * so identical rows such as duplicate log lines still get unique, stable keys.
 */
export function keyed<T>(items: readonly T[], keyOf: (item: T) => string): [string, T][] {
  const seen = new Map<string, number>();
  return items.map((item) => {
    const base = keyOf(item);
    const count = seen.get(base) ?? 0;
    seen.set(base, count + 1);
    return [count === 0 ? base : `${base}#${count}`, item];
  });
}

/** Content key for a log row. */
export function logKey(log: LogRecord): string {
  return `${log.timestampMs}|${log.service}|${log.severity}|${log.body}`;
}
