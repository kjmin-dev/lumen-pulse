import { createChart } from '@lumen-ticks/core';
import { type LatencyRollupBucket, parseFilterDsl, rollupsToLumenTicks } from '@lumen-pulse/web';
import { useEffect, useMemo, useRef, useState } from 'react';

interface DemoSpan {
  readonly spanId: string;
  readonly traceId: string;
  readonly service: string;
  readonly name: string;
  readonly status: 'ok' | 'error';
  readonly durationMs: number;
  readonly logLine: string;
}

const ROLLUPS: readonly LatencyRollupBucket[] = Array.from({ length: 18 }, (_, i) => ({
  bucketStartMs: 1_764_590_000_000 + i * 10_000,
  service: 'checkout',
  totalCount: 120 + i * 5,
  errorCount: i === 12 ? 9 : 1,
  p50Ms: 28 + (i % 4) * 5,
  p95Ms: i === 12 ? 412 : 95 + (i % 5) * 18,
  maxMs: i === 12 ? 640 : 180,
}));

const SPANS: readonly DemoSpan[] = [
  {
    spanId: '00f067aa0ba902b7',
    traceId: '4bf92f3577b34da6',
    service: 'checkout',
    name: 'POST /api/orders',
    status: 'error',
    durationMs: 412,
    logLine: 'payment gateway deadline exceeded after 400ms',
  },
  {
    spanId: '22c917aa0ba90112',
    traceId: '8ac12f3577b34da9',
    service: 'checkout',
    name: 'POST /api/coupons/verify',
    status: 'ok',
    durationMs: 44,
    logLine: 'coupon percentage applied',
  },
  {
    spanId: '77a012aa0ba90991',
    traceId: '9ff00f3577b34db1',
    service: 'catalog',
    name: 'GET /api/inventory',
    status: 'ok',
    durationMs: 19,
    logLine: 'sqlite wal cache hit',
  },
];

export function App() {
  const [dsl, setDsl] = useState('service:checkout duration:>30ms');
  const chartRef = useRef<HTMLDivElement | null>(null);
  const series = useMemo(() => rollupsToLumenTicks(ROLLUPS), []);
  const filter = useMemo(() => parseFilterDsl(dsl), [dsl]);

  const filteredSpans = useMemo(
    () =>
      SPANS.filter((span) => {
        if (filter.service && span.service !== filter.service) return false;
        if (filter.status && span.status !== filter.status) return false;
        if (filter.minDurationMs !== null && span.durationMs <= filter.minDurationMs) return false;
        if (filter.text && !`${span.name} ${span.logLine}`.toLowerCase().includes(filter.text)) {
          return false;
        }
        return true;
      }),
    [filter],
  );

  useEffect(() => {
    const el = chartRef.current;
    if (!el) return undefined;
    const chart = createChart(el, { worker: false, theme: 'dark', height: 210 });
    const p95 = chart.addSeries('line');
    p95.setData([...series.p95Series]);
    chart.timeScale().fitContent();
    return () => {
      chart.destroy();
    };
  }, [series]);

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
          <span className="font-mono text-xs text-zinc-400">SQLite WAL · &lt;20 MB binary</span>
        </div>
        <input
          type="text"
          value={dsl}
          onChange={(e) => setDsl(e.target.value)}
          placeholder='service:checkout status:error duration:>150ms "deadline"'
          className="w-full rounded-lg border border-zinc-700 bg-zinc-900 px-3.5 py-2 font-mono text-sm text-zinc-100 focus:border-violet-500 focus:outline-none"
        />
      </header>

      <section className="rounded-xl border border-zinc-800 bg-zinc-900/60 p-4">
        <h2 className="mb-2 text-sm font-medium text-zinc-300">
          10s Rollup p95 Latency (ms · @lumen-ticks/core)
        </h2>
        <div ref={chartRef} className="w-full overflow-hidden rounded-lg" />
      </section>

      <section className="space-y-2 rounded-xl border border-zinc-800 bg-zinc-900/60 p-4">
        <h2 className="text-sm font-medium text-zinc-300">
          Matched Spans &amp; Correlated FTS5 Logs ({filteredSpans.length})
        </h2>
        {filteredSpans.map((span) => (
          <div
            key={span.spanId}
            className="rounded-lg border border-zinc-800 bg-zinc-950/70 px-4 py-3 text-sm"
          >
            <div className="flex items-center justify-between">
              <div>
                <span className="mr-2 rounded bg-zinc-800 px-2 py-0.5 font-mono text-xs text-zinc-300">
                  {span.service}
                </span>
                <span className="font-medium text-zinc-100">{span.name}</span>
              </div>
              <span
                className={`font-mono text-xs ${
                  span.status === 'error' ? 'text-rose-400' : 'text-emerald-400'
                }`}
              >
                {span.status.toUpperCase()} · {span.durationMs} ms
              </span>
            </div>
            <p className="mt-1 font-mono text-xs text-zinc-400">
              trace={span.traceId} · {span.logLine}
            </p>
          </div>
        ))}
      </section>
    </div>
  );
}
