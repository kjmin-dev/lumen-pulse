import { parseFilterDsl } from '@lumen-pulse/web';
import { lazy, Suspense, useCallback, useMemo, useState } from 'react';
import { StorageStatus } from './StorageStatus.js';
import { fetchLogs, fetchRollups, fetchSpans, fetchStats } from './api.js';
import { ExceptionStack } from './ExceptionStack.js';
import { HeatmapPanel, type OpenTrace } from './HeatmapPanel.js';
import { LiveTail } from './LiveTail.js';
import { SourceMapsPanel } from './SourceMapsPanel.js';
import { TraceWaterfall } from './TraceWaterfall.js';
import { useDebounced, useResource, useTicker } from './useResource.js';
import { formatDuration, keyed, logKey, severityClass } from './waterfall.js';

const WINDOWS = [
  { label: '5m', ms: 5 * 60_000 },
  { label: '15m', ms: 15 * 60_000 },
  { label: '1h', ms: 60 * 60_000 },
  { label: '6h', ms: 6 * 60 * 60_000 },
  { label: '24h', ms: 24 * 60 * 60_000 },
] as const;

// The chart library is loaded with the first chart, not with the app shell.
const RollupChart = lazy(() =>
  import('./RollupChart.js').then((m) => ({ default: m.RollupChart })),
);

const REFRESH_MS = 10_000;
const timeFormat = new Intl.DateTimeFormat(undefined, {
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
  hour12: false,
});

function formatTime(ms: number): string {
  return timeFormat.format(new Date(ms));
}

export function App() {
  const [dsl, setDsl] = useState('service:checkout status:error');
  const [windowMs, setWindowMs] = useState<number>(WINDOWS[1].ms);
  const [autoRefresh, setAutoRefresh] = useState(true);
  const [liveTail, setLiveTail] = useState(true);
  const [opened, setOpened] = useState<OpenTrace | null>(null);
  const [drillMs, setDrillMs] = useState<number | null>(null);
  const selectedTrace = opened?.traceId ?? null;
  const setSelectedTrace = useCallback((traceId: string) => {
    setOpened({ traceId, spanId: null, at: null });
  }, []);
  const openTrace = useCallback((open: OpenTrace) => {
    setOpened(open);
    setDrillMs(null);
  }, []);
  // Time from the input that opened a trace to the commit that shows its waterfall.
  const measureDrill = useCallback((at: number) => {
    const end = performance.now();
    performance.measure('lumen-pulse:drill', { start: at, end });
    setDrillMs(end - at);
  }, []);
  const drillStart = opened?.at ?? null;

  const query = useDebounced(dsl.trim(), 350);
  const tick = useTicker(REFRESH_MS, autoRefresh);
  // The chart is scoped by the DSL's `service:` predicate; other predicates filter the lists.
  const service = useMemo(() => parseFilterDsl(query).service, [query]);

  const stats = useResource(`stats|${tick}`, fetchStats);
  const rollups = useResource(`rollups|${service ?? '*'}|${windowMs}|${tick}`, (signal) =>
    fetchRollups(service, Date.now() - windowMs, signal),
  );
  const spans = useResource(`spans|${query}|${tick}`, (signal) => fetchSpans(query, signal));
  const logs = useResource(`logs|${query}|${tick}`, (signal) => fetchLogs(query, signal));

  return (
    <div className="mx-auto max-w-6xl space-y-6 p-6">
      <header className="space-y-3 border-b border-zinc-800 pb-4">
        <p className="font-mono text-xs uppercase tracking-widest text-violet-400">
          lumen-pulse · single-binary OTel micro-APM
        </p>
        <div className="flex flex-wrap items-center justify-between gap-4">
          <h1 className="text-2xl font-semibold tracking-tight">
            Traces, FTS5 Logs &amp; Web Vitals
          </h1>
          <span className="font-mono text-xs text-zinc-400">
            {stats.data
              ? `${stats.data.spans.toLocaleString()} spans · ${stats.data.logs.toLocaleString()} logs · ${stats.data.rumEvents.toLocaleString()} RUM beacons${stats.data.sourcemaps > 0 ? ` · ${stats.data.sourcemaps.toLocaleString()} maps` : ''}`
              : (stats.error ?? 'connecting…')}
            {stats.data && <StorageStatus disk={stats.data.disk} backup={stats.data.backup} />}
          </span>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <input
            type="text"
            aria-label="Pipe-filter query"
            value={dsl}
            onChange={(e) => setDsl(e.target.value)}
            placeholder='service:checkout status:error duration:>150ms "deadline" | limit 50'
            spellCheck={false}
            className="min-w-0 flex-1 rounded-lg border border-zinc-700 bg-zinc-900 px-3.5 py-2 font-mono text-sm text-zinc-100 focus:border-violet-500 focus:outline-none"
          />
          <select
            aria-label="Chart time window"
            value={windowMs}
            onChange={(e) => setWindowMs(Number(e.target.value))}
            className="rounded-lg border border-zinc-700 bg-zinc-900 px-2 py-2 font-mono text-sm text-zinc-200"
          >
            {WINDOWS.map((w) => (
              <option key={w.label} value={w.ms}>
                last {w.label}
              </option>
            ))}
          </select>
          <label className="flex items-center gap-1.5 font-mono text-xs text-zinc-400">
            <input
              type="checkbox"
              checked={autoRefresh}
              onChange={(e) => setAutoRefresh(e.target.checked)}
            />
            auto-refresh {REFRESH_MS / 1000}s
          </label>
        </div>
        <p className="font-mono text-[11px] text-zinc-500">
          Spans match <code>service:</code> <code>status:</code> <code>duration:</code> and name
          text; logs match <code>service:</code> <code>level:</code> and FTS5 phrases. The live tail
          applies the same predicates to records as they arrive.
        </p>
      </header>

      <section className="rounded-xl border border-zinc-800 bg-zinc-900/60 p-4">
        <h2 className="mb-2 flex items-center justify-between text-sm font-medium text-zinc-300">
          <span>
            10s rollup latency{' '}
            <span className="font-mono text-xs text-zinc-500">
              {service ?? 'all services'} · <span className="text-sky-400">p50</span> ·{' '}
              <span className="text-violet-400">p95</span>
            </span>
          </span>
          {rollups.error && <span className="text-xs text-rose-400">{rollups.error}</span>}
        </h2>
        <Suspense fallback={<div className="h-[210px] animate-pulse rounded-lg bg-zinc-900" />}>
          <RollupChart buckets={rollups.data ?? []} />
        </Suspense>
        {rollups.data?.length === 0 && (
          <p className="mt-2 text-xs text-zinc-500">
            No spans in this window. Point an OTLP exporter at <code>http://127.0.0.1:4318</code> or
            run <code>lumen-pulse seed</code>.
          </p>
        )}
      </section>

      <LiveTail
        query={query}
        enabled={liveTail}
        onToggle={setLiveTail}
        onSelectTrace={setSelectedTrace}
      />

      <HeatmapPanel
        query={query}
        windowMs={windowMs}
        tick={tick}
        drillMs={drillMs}
        onOpenTrace={openTrace}
      />

      {opened && (
        <TraceWaterfall
          key={opened.traceId}
          traceId={opened.traceId}
          highlightSpanId={opened.spanId}
          onClose={() => setOpened(null)}
          onPainted={drillStart === null ? undefined : () => measureDrill(drillStart)}
        />
      )}

      <div className="grid gap-6 lg:grid-cols-2">
        <section className="space-y-2 rounded-xl border border-zinc-800 bg-zinc-900/60 p-4">
          <h2 className="text-sm font-medium text-zinc-300">
            Matched spans ({spans.data?.length ?? 0})
          </h2>
          {spans.error && <p className="text-xs text-rose-400">{spans.error}</p>}
          {spans.data?.map((span) => (
            <button
              type="button"
              // Span ids are only unique within a trace.
              key={`${span.traceId}:${span.spanId}`}
              onClick={() => setSelectedTrace(span.traceId)}
              className={`block w-full rounded-lg border px-3 py-2 text-left text-sm hover:border-violet-600 ${
                selectedTrace === span.traceId
                  ? 'border-violet-700 bg-violet-950/30'
                  : 'border-zinc-800 bg-zinc-950/70'
              }`}
            >
              <div className="flex items-center justify-between gap-2">
                <div className="min-w-0 truncate">
                  <span className="mr-2 rounded bg-zinc-800 px-2 py-0.5 font-mono text-xs text-zinc-300">
                    {span.service}
                  </span>
                  <span className="font-medium text-zinc-100">{span.name}</span>
                </div>
                <span
                  className={`shrink-0 font-mono text-xs ${
                    span.status === 'error' ? 'text-rose-400' : 'text-emerald-400'
                  }`}
                >
                  {span.status.toUpperCase()} · {formatDuration(span.durationMs)}
                </span>
              </div>
              <p className="mt-1 truncate font-mono text-xs text-zinc-500">
                {formatTime(span.startedAtMs)} · trace={span.traceId}
              </p>
            </button>
          ))}
        </section>

        <section className="space-y-2 rounded-xl border border-zinc-800 bg-zinc-900/60 p-4">
          <h2 className="text-sm font-medium text-zinc-300">
            Matched FTS5 logs ({logs.data?.length ?? 0})
          </h2>
          {logs.error && <p className="text-xs text-rose-400">{logs.error}</p>}
          {keyed(logs.data ?? [], logKey).map(([key, log]) => (
            <div
              key={key}
              className="rounded-lg border border-zinc-800 bg-zinc-950/70 px-3 py-2 font-mono text-xs"
            >
              <div className="flex items-center justify-between gap-2">
                <span>
                  <span className="text-zinc-500">{formatTime(log.timestampMs)}</span>{' '}
                  <span className={severityClass(log.severity)}>{log.severity}</span>{' '}
                  <span className="text-zinc-400">{log.service}</span>
                </span>
                {log.traceId && (
                  <button
                    type="button"
                    onClick={() => log.traceId && setSelectedTrace(log.traceId)}
                    className="shrink-0 text-violet-400 hover:text-violet-300"
                  >
                    trace →
                  </button>
                )}
              </div>
              <p className="mt-1 break-words text-zinc-200">{log.body}</p>
              <ExceptionStack attributes={log.attributes} />
            </div>
          ))}
        </section>
      </div>

      <SourceMapsPanel tick={tick} />
    </div>
  );
}
