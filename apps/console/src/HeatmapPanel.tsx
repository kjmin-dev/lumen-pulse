import { lazy, Suspense, useEffect, useRef, useState } from 'react';
import { fetchHeatmap, fetchSpansWithin, type SpanRecord } from './api.js';
import { formatLatencyUs } from './heatmap.js';
import type { HeatmapSelection } from './LatencyHeatmap.js';
import { useResource } from './useResource.js';
import { formatDuration } from './waterfall.js';

// The chart library is loaded with the first chart, not with the app shell.
const LatencyHeatmap = lazy(() =>
  import('./LatencyHeatmap.js').then((m) => ({ default: m.LatencyHeatmap })),
);

type ListedSpan = Pick<
  SpanRecord,
  'traceId' | 'spanId' | 'service' | 'name' | 'status' | 'startedAtMs' | 'durationMs'
>;

/** Wanted time columns; the server snaps their width to a round step. */
const COLUMNS = 120;

const clock = new Intl.DateTimeFormat(undefined, {
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
  hour12: false,
});

/** A trace to open: `at` is when the input that asked for it happened (`performance.now()`). */
export interface OpenTrace {
  readonly traceId: string;
  readonly spanId: string | null;
  readonly at: number | null;
}

/**
 * Latency heatmap of the spans the DSL selects in the chart window, with drag-to-zoom selection
 * and drill-down into the selection's slowest traces. Refreshing pauses while a selection is open
 * so the matrix under it does not move.
 */
export function HeatmapPanel({
  query,
  windowMs,
  tick,
  drillMs,
  onOpenTrace,
}: {
  readonly query: string;
  readonly windowMs: number;
  readonly tick: number;
  /** Selection-to-waterfall time of the last drill, once its waterfall rendered. */
  readonly drillMs: number | null;
  readonly onOpenTrace: (open: OpenTrace) => void;
}) {
  const [selection, setSelection] = useState<HeatmapSelection | null>(null);
  const [pinnedTick, setPinnedTick] = useState<number | null>(null);
  const heatTick = pinnedTick ?? tick;
  const heat = useResource(`heatmap|${query}|${windowMs}|${heatTick}`, (signal) => {
    const now = Date.now();
    return fetchHeatmap(query, now - windowMs, now, COLUMNS, signal);
  });

  // A new query or window starts over.
  const scope = `${query}|${windowMs}`;
  const [selectionScope, setSelectionScope] = useState(scope);
  if (selectionScope !== scope) {
    setSelectionScope(scope);
    setSelection(null);
    setPinnedTick(null);
  }

  const bounds = selection?.bounds;
  const spans = useResource(
    bounds
      ? `within|${query}|${bounds.fromMs}|${bounds.toMs}|${bounds.minUs}|${bounds.maxUs}`
      : null,
    (signal) =>
      bounds ? fetchSpansWithin(query, bounds, signal) : Promise.resolve<readonly SpanRecord[]>([]),
  );

  // Without an exemplar known to be the slowest, open the slowest span once the list arrives.
  const openedFor = useRef<HeatmapSelection | null>(null);
  const first = spans.data?.[0];
  useEffect(() => {
    if (!selection || selection.drill.slowest || openedFor.current === selection || !first) return;
    openedFor.current = selection;
    onOpenTrace({ traceId: first.traceId, spanId: first.spanId, at: selection.at });
  }, [selection, first, onOpenTrace]);

  const select = (next: HeatmapSelection) => {
    setSelection(next);
    setPinnedTick(tick);
    const slowest = next.drill.slowest;
    if (slowest) {
      // Same event, same commit: the prefetched waterfall renders with the selection.
      openedFor.current = next;
      onOpenTrace({ traceId: slowest.traceId, spanId: slowest.spanId, at: next.at });
    }
  };
  const clear = () => {
    setSelection(null);
    setPinnedTick(null);
  };

  // Exemplars show at once; the complete list replaces them when it arrives.
  const listed: readonly ListedSpan[] = spans.data ?? selection?.drill.exemplars ?? [];

  return (
    <section className="space-y-3 rounded-xl border border-zinc-800 bg-zinc-900/60 p-4">
      <h2 className="flex flex-wrap items-center justify-between gap-2 text-sm font-medium text-zinc-300">
        <span>
          Latency heatmap{' '}
          <span className="font-mono text-xs text-zinc-500">
            {heat.data
              ? `${heat.data.total.toLocaleString()} spans · ${heat.data.columnMs / 1000}s columns · 8 rows per doubling`
              : 'loading…'}
            {pinnedTick !== null && ' · paused while a selection is open'}
          </span>
        </span>
        {heat.error && <span className="text-xs text-rose-400">{heat.error}</span>}
      </h2>

      <Suspense fallback={<div className="h-[280px] animate-pulse rounded-lg bg-zinc-900" />}>
        <LatencyHeatmap heat={heat.data} zoomed={selection !== null} onSelect={select} />
      </Suspense>

      {selection && (
        <div className="space-y-2 rounded-lg border border-sky-900/70 bg-sky-950/20 p-3">
          <div className="flex flex-wrap items-center justify-between gap-2 font-mono text-xs text-zinc-300">
            <span>
              {clock.format(selection.bounds.fromMs)}–{clock.format(selection.bounds.toMs)} ·{' '}
              {formatLatencyUs(selection.bounds.minUs)}–{formatLatencyUs(selection.bounds.maxUs)} ·{' '}
              {selection.drill.count.toLocaleString()} spans
              {selection.drill.slowest ? (
                <span className="text-emerald-400"> · slowest known locally</span>
              ) : (
                <span className="text-zinc-500"> · slowest from /api/spans</span>
              )}
              {drillMs !== null && (
                <span className="text-amber-300"> · waterfall in {drillMs.toFixed(1)} ms</span>
              )}
            </span>
            <button
              type="button"
              onClick={clear}
              className="rounded border border-zinc-700 px-2 py-0.5 text-zinc-400 hover:border-zinc-500 hover:text-zinc-200"
            >
              Clear &amp; zoom out
            </button>
          </div>
          {spans.error && <p className="text-xs text-rose-400">{spans.error}</p>}
          <ol className="max-h-56 space-y-1 overflow-y-auto font-mono text-xs">
            {listed.map((span) => (
              <li key={`${span.traceId}:${span.spanId}`}>
                <button
                  type="button"
                  onClick={(event) =>
                    onOpenTrace({ traceId: span.traceId, spanId: span.spanId, at: event.timeStamp })
                  }
                  className="flex w-full items-center gap-2 rounded px-2 py-1 text-left hover:bg-zinc-800/70"
                >
                  <span className="shrink-0 text-zinc-500">{clock.format(span.startedAtMs)}</span>
                  <span className="shrink-0 text-zinc-400">{span.service}</span>
                  <span className="min-w-0 flex-1 truncate text-zinc-100">{span.name}</span>
                  <span
                    className={`shrink-0 ${span.status === 'error' ? 'text-rose-400' : 'text-emerald-400'}`}
                  >
                    {formatDuration(span.durationMs)}
                  </span>
                </button>
              </li>
            ))}
          </ol>
        </div>
      )}
    </section>
  );
}
