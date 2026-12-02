import { type ChartApi, createChart, type SeriesApi } from '@lumen-ticks/core';
import { type LatencyRollupBucket, rollupsToLumenTicks } from '@lumen-pulse/web';
import { useEffect, useMemo, useRef } from 'react';

interface ChartHandles {
  readonly chart: ChartApi;
  readonly p50: SeriesApi<'line'>;
  readonly p95: SeriesApi<'line'>;
}

/** p50/p95 latency lines over 10s rollup buckets, rendered by `@lumen-ticks/core`. */
export function RollupChart({ buckets }: { readonly buckets: readonly LatencyRollupBucket[] }) {
  const containerRef = useRef<HTMLDivElement | null>(null);
  const handlesRef = useRef<ChartHandles | null>(null);
  const series = useMemo(() => rollupsToLumenTicks(buckets), [buckets]);

  useEffect(() => {
    const el = containerRef.current;
    if (!el) return undefined;
    const chart = createChart(el, {
      worker: false,
      theme: 'dark',
      height: 210,
      autoSize: true,
      // Match the span and log lists, which show the browser's local time.
      localization: { timeZone: 'local' },
    });
    handlesRef.current = {
      chart,
      p50: chart.addSeries('line', { id: 'p50', color: '#38bdf8', lineWidth: 1 }),
      p95: chart.addSeries('line', { id: 'p95', color: '#a78bfa', lineWidth: 2 }),
    };
    return () => {
      handlesRef.current = null;
      chart.destroy();
    };
  }, []);

  useEffect(() => {
    const handles = handlesRef.current;
    if (!handles) return;
    handles.p50.setData([...series.p50Series]);
    handles.p95.setData([...series.p95Series]);
    if (series.p95Series.length > 0) handles.chart.timeScale().fitContent();
  }, [series]);

  return <div ref={containerRef} className="h-[210px] w-full overflow-hidden rounded-lg" />;
}
