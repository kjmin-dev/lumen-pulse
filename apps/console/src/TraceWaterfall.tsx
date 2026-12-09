import { useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import type { JsonValue, TraceDetail } from './api.js';
import { ExceptionStack } from './ExceptionStack.js';
import { cachedTrace, loadTrace } from './traceCache.js';
import {
  buildWaterfall,
  formatDuration,
  formatOffset,
  keyed,
  logKey,
  severityClass,
} from './waterfall.js';

function formatAttribute(value: JsonValue): string {
  return typeof value === 'string' ? value : JSON.stringify(value);
}

interface TraceState {
  readonly data: TraceDetail | null;
  readonly error: string | null;
  /** Whether the first render already had the trace (prefetched into the cache). */
  readonly prefetched: boolean;
}

/**
 * The trace, from the cache when it is there (a prefetched heatmap exemplar renders in the same
 * commit as the selection that opened it), otherwise loaded once. Mount one per trace id.
 */
function useTrace(traceId: string): TraceState & { readonly loading: boolean } {
  const [state, setState] = useState<TraceState>(() => {
    const data = cachedTrace(traceId) ?? null;
    return { data, error: null, prefetched: data !== null };
  });
  useEffect(() => {
    if (cachedTrace(traceId)) return undefined;
    let live = true;
    loadTrace(traceId).then(
      (data) => {
        if (live) setState({ data, error: null, prefetched: false });
      },
      (error: unknown) => {
        if (!live) return;
        const message = error instanceof Error ? error.message : String(error);
        setState({ data: null, error: message, prefetched: false });
      },
    );
    return () => {
      live = false;
    };
  }, [traceId]);
  return { ...state, loading: state.data === null && state.error === null };
}

/** Span tree on a shared time axis plus the logs correlated to the trace by `traceId`. */
export function TraceWaterfall({
  traceId,
  highlightSpanId,
  onClose,
  onPainted,
}: {
  readonly traceId: string;
  /** A span to mark (the heatmap exemplar that opened the trace). */
  readonly highlightSpanId?: string | null;
  readonly onClose: () => void;
  /** Called once, in the commit that first shows the span rows (before the browser paints). */
  readonly onPainted?: (() => void) | undefined;
}) {
  const trace = useTrace(traceId);
  const waterfall = useMemo(() => buildWaterfall(trace.data?.spans ?? []), [trace.data]);
  const painted = useRef(false);
  const hasRows = waterfall.rows.length > 0;
  useLayoutEffect(() => {
    if (!hasRows || painted.current) return;
    painted.current = true;
    onPainted?.();
  }, [hasRows, onPainted]);

  return (
    <section
      aria-label="Trace waterfall"
      data-prefetched={trace.prefetched}
      className="space-y-3 rounded-xl border border-violet-900/60 bg-zinc-900/80 p-4"
    >
      <div className="flex items-center justify-between gap-3">
        <h2 className="text-sm font-medium text-zinc-300">
          Trace <span className="font-mono text-violet-300">{traceId}</span>
          {trace.data && (
            <span className="ml-2 font-mono text-xs text-zinc-500">
              {trace.data.spans.length} spans · {trace.data.logs.length} logs ·{' '}
              {formatDuration(waterfall.totalMs)}
            </span>
          )}
        </h2>
        <button
          type="button"
          onClick={onClose}
          className="rounded border border-zinc-700 px-2 py-0.5 text-xs text-zinc-400 hover:border-zinc-500 hover:text-zinc-200"
        >
          Close
        </button>
      </div>

      {trace.error && <p className="text-sm text-rose-400">{trace.error}</p>}
      {trace.loading && !trace.data && <p className="text-sm text-zinc-500">Loading trace…</p>}

      {waterfall.rows.length > 0 && (
        <div className="space-y-1">
          {waterfall.rows.map((row) => (
            <div
              key={row.span.spanId}
              className={`grid grid-cols-[minmax(0,2fr)_minmax(0,3fr)] items-center gap-3 rounded text-xs ${
                row.span.spanId === highlightSpanId
                  ? 'bg-amber-500/10 ring-1 ring-amber-500/60'
                  : ''
              }`}
              title={Object.entries(row.span.attributes)
                .filter(([k]) => !k.startsWith('otel.'))
                .map(([k, v]) => `${k}=${formatAttribute(v)}`)
                .join('\n')}
            >
              <div className="truncate" style={{ paddingLeft: `${row.depth * 14}px` }}>
                <span className="mr-1.5 rounded bg-zinc-800 px-1.5 py-0.5 font-mono text-[10px] text-zinc-400">
                  {row.span.service}
                </span>
                <span className={row.span.status === 'error' ? 'text-rose-300' : 'text-zinc-200'}>
                  {row.span.name}
                </span>
                {row.orphan && <span className="ml-1 text-amber-400">(parent missing)</span>}
              </div>
              <div className="relative h-5 rounded bg-zinc-950/80">
                <div
                  className={`absolute top-1 h-3 rounded-sm ${
                    row.span.status === 'error' ? 'bg-rose-500/80' : 'bg-violet-500/70'
                  }`}
                  style={{ left: `${row.left * 100}%`, width: `${row.width * 100}%` }}
                />
                <span className="absolute right-1 top-0.5 font-mono text-[10px] text-zinc-400">
                  {formatOffset(row.offsetMs)} · {formatDuration(row.durationMs)}
                </span>
              </div>
            </div>
          ))}
        </div>
      )}

      {trace.data && trace.data.logs.length > 0 && (
        <div className="space-y-1 border-t border-zinc-800 pt-3">
          <h3 className="text-xs font-medium uppercase tracking-wider text-zinc-500">
            Correlated logs
          </h3>
          {keyed(trace.data.logs, logKey).map(([key, log]) => (
            <div key={key} className="font-mono text-xs text-zinc-300">
              <p>
                <span className="text-zinc-500">
                  {formatOffset(log.timestampMs - waterfall.startMs)}
                </span>{' '}
                <span className={severityClass(log.severity)}>{log.severity}</span>{' '}
                <span className="text-zinc-500">{log.service}</span> {log.body}
              </p>
              <ExceptionStack attributes={log.attributes} />
            </div>
          ))}
        </div>
      )}
    </section>
  );
}
