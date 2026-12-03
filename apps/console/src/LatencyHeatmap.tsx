import { type ChartApi, createChart, type HeatmapSeriesApi } from '@lumen-ticks/core';
import { useEffect, useRef, useState } from 'react';
import type { LatencyHeatmap as Heatmap } from './api.js';
import {
  boundsOf,
  type CellRange,
  type ChartPoint,
  cellAt,
  cellRange,
  type Drill,
  drill,
  formatLatencyUs,
  type LatencyTick,
  latencyTicks,
  rowLog2,
  slowestExemplars,
  toHeatmapGrid,
} from './heatmap.js';
import type { SpanBounds } from './api.js';
import { prefetchTrace } from './traceCache.js';

/** A committed selection: the cells, their `/api/spans` bounds, and what is known locally. */
export interface HeatmapSelection {
  readonly range: CellRange;
  readonly bounds: SpanBounds;
  readonly drill: Drill;
  /** `performance.now()` time of the input that made it (the pointer release). */
  readonly at: number;
}

interface Handles {
  readonly chart: ChartApi;
  readonly series: HeatmapSeriesApi;
}

interface Hover {
  readonly column: number;
  readonly row: number;
  readonly count: number;
}

const HEIGHT = 260;
/** Pointer travel (CSS px) below which a press counts as a click on one cell. */
const CLICK_SLOP = 4;
/** Exemplar traces prefetched whenever a heatmap arrives. */
const PREFETCH_SLOWEST = 8;

const clock = new Intl.DateTimeFormat(undefined, {
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
  hour12: false,
});

/**
 * Span latency heatmap (time × log latency) on `@lumen-ticks/core`'s GPU heatmap series
 * (WebGPU, WebGL2 where WebGPU is unavailable). Drag to select and zoom into a region, click to
 * pick one cell. Exemplar traces under the pointer and in the selection are prefetched, so the
 * slowest trace of an outlier cluster opens with no request.
 */
export function LatencyHeatmap({
  heat,
  zoomed,
  onSelect,
}: {
  readonly heat: Heatmap | null;
  /** Whether the view is zoomed into a selection; false resets it to the whole matrix. */
  readonly zoomed: boolean;
  readonly onSelect: (selection: HeatmapSelection) => void;
}) {
  const containerRef = useRef<HTMLDivElement | null>(null);
  const handlesRef = useRef<Handles | null>(null);
  const heatRef = useRef<Heatmap | null>(heat);
  const onSelectRef = useRef(onSelect);
  const [ticks, setTicks] = useState<readonly { readonly y: number; readonly tick: LatencyTick }[]>(
    [],
  );
  const [brush, setBrush] = useState<{ x0: number; y0: number; x1: number; y1: number } | null>(
    null,
  );
  const [hover, setHover] = useState<Hover | null>(null);
  const [renderer, setRenderer] = useState<string>('…');

  useEffect(() => {
    heatRef.current = heat;
    onSelectRef.current = onSelect;
  });

  /** Re-reads the price axis so the latency labels follow the view. */
  const relabel = useRef<() => void>(() => undefined);

  // Chart, axis labels, hover, and brush: created once.
  useEffect(() => {
    const el = containerRef.current;
    if (!el) return undefined;
    const chart = createChart(el, {
      worker: false,
      theme: 'dark',
      height: HEIGHT,
      autoSize: true,
      markRenderer: 'auto',
      localization: { timeZone: 'local' },
      // The price axis is log2(µs); the gutter beside the chart labels it in latency units.
      priceScale: { visible: false, scaleMargins: { top: 0.03, bottom: 0.03 } },
      grid: { horzLines: { visible: false } },
    });
    const series = chart.addSeries('heatmap', {
      id: 'latency',
      timeline: true,
      autoscale: true,
      // Every color, the lowest included, stands out from the dark background.
      palette: ['#3730a3', '#7c3aed', '#db2777', '#f97316', '#fde047'],
      valueScale: 'log',
      valueMin: 1,
    });
    handlesRef.current = { chart, series };

    relabel.current = () => {
      const range = series.priceScale().getVisibleRange();
      if (!range) {
        setTicks([]);
        return;
      }
      setTicks(
        latencyTicks(range.from, range.to).flatMap((tick) => {
          const y = series.priceToCoordinate(tick.log2);
          return y === null ? [] : [{ y, tick }];
        }),
      );
    };
    const stopRange = chart.timeScale().subscribe('visibleLogicalRangeChange', () => {
      relabel.current();
    });
    const resize = new ResizeObserver(() => relabel.current());
    resize.observe(el);

    const pointAt = (x: number, y: number): ChartPoint | null => {
      const timeMs = chart.timeScale().coordinateToTime(x);
      const log2 = series.coordinateToPrice(y);
      return timeMs === null || log2 === null ? null : { timeMs, log2 };
    };

    const stopHover = chart.subscribe('crosshairMove', (event) => {
      const current = heatRef.current;
      const p = event.point;
      if (!current || !p || Number.isNaN(p.y)) {
        setHover(null);
        return;
      }
      const at = pointAt(p.x, p.y);
      const cell = at && cellAt(current, at);
      if (!cell) {
        setHover(null);
        return;
      }
      const count = current.counts[cell.column * current.rows + cell.row] ?? 0;
      setHover({ ...cell, count });
      const exemplar = current.exemplars.find(
        (e) => e.column === cell.column && e.row === cell.row,
      );
      if (exemplar) prefetchTrace(exemplar.traceId);
    });

    // Dragging selects instead of panning: the press is taken in the capture phase, before the
    // chart sees it. The wheel still zooms the time axis.
    let drag: { x0: number; y0: number; x1: number; y1: number; prefetched: string } | null = null;
    let frame = 0;
    const local = (event: PointerEvent) => {
      const rect = chart.element().getBoundingClientRect();
      return { x: event.clientX - rect.left, y: event.clientY - rect.top };
    };
    const rangeOf = (d: { x0: number; y0: number; x1: number; y1: number }): CellRange | null => {
      const current = heatRef.current;
      const a = pointAt(d.x0, d.y0);
      const b = pointAt(d.x1, d.y1);
      return current && a && b ? cellRange(current, a, b) : null;
    };
    const onMove = (event: PointerEvent) => {
      if (!drag) return;
      const { x, y } = local(event);
      drag = { ...drag, x1: x, y1: y };
      const shown = drag;
      if (frame === 0) {
        frame = requestAnimationFrame(() => {
          frame = 0;
          setBrush({ x0: shown.x0, y0: shown.y0, x1: shown.x1, y1: shown.y1 });
          // Warm the trace the release would open.
          const current = heatRef.current;
          const range = rangeOf(shown);
          const slowest = current && range ? drill(current, range).slowest : null;
          if (slowest && drag && slowest.traceId !== drag.prefetched) {
            drag = { ...drag, prefetched: slowest.traceId };
            prefetchTrace(slowest.traceId);
          }
        });
      }
    };
    const onUp = (event: PointerEvent) => {
      window.removeEventListener('pointermove', onMove);
      window.removeEventListener('pointerup', onUp);
      if (!drag) return;
      const { x, y } = local(event);
      const done = { ...drag, x1: x, y1: y };
      drag = null;
      setBrush(null);
      const current = heatRef.current;
      const click = Math.hypot(done.x1 - done.x0, done.y1 - done.y0) < CLICK_SLOP;
      const range = rangeOf(click ? { ...done, x1: done.x0, y1: done.y0 } : done);
      if (!current || !range) return;
      if (!click) {
        // Drag-to-zoom: the view becomes the selected cells.
        chart.timeScale().setVisibleRange({
          from: current.startMs + range.col0 * current.columnMs,
          to: current.startMs + range.col1 * current.columnMs,
        });
        series.priceScale().setVisibleRange({
          from: rowLog2(current, range.row0),
          to: rowLog2(current, range.row1 + 1),
        });
        chart.whenIdle().then(
          () => relabel.current(),
          () => undefined,
        );
      }
      onSelectRef.current({
        range,
        bounds: boundsOf(current, range),
        drill: drill(current, range),
        at: event.timeStamp,
      });
    };
    const onDown = (event: PointerEvent) => {
      if (event.button !== 0 || !heatRef.current || heatRef.current.rows === 0) return;
      event.stopPropagation();
      event.preventDefault();
      const { x, y } = local(event);
      drag = { x0: x, y0: y, x1: x, y1: y, prefetched: '' };
      window.addEventListener('pointermove', onMove);
      window.addEventListener('pointerup', onUp);
    };
    el.addEventListener('pointerdown', onDown, { capture: true });

    return () => {
      el.removeEventListener('pointerdown', onDown, { capture: true });
      window.removeEventListener('pointermove', onMove);
      window.removeEventListener('pointerup', onUp);
      if (frame !== 0) cancelAnimationFrame(frame);
      stopHover();
      stopRange();
      resize.disconnect();
      handlesRef.current = null;
      chart.destroy();
    };
  }, []);

  // New data: replace the matrix, fit it, and prefetch the slowest exemplars.
  useEffect(() => {
    const handles = handlesRef.current;
    if (!handles) return;
    const grid = heat ? toHeatmapGrid(heat) : null;
    handles.series.setData(grid ?? { priceStart: 0, priceStep: 1, rows: 1, time: [], values: [] });
    if (heat) for (const e of slowestExemplars(heat, PREFETCH_SLOWEST)) prefetchTrace(e.traceId);
    let live = true;
    handles.chart.whenIdle().then(
      () => {
        if (!live) return;
        handles.chart.timeScale().fitContent();
        handles.series.priceScale().applyOptions({ autoScale: true });
        setRenderer(handles.series.renderer().effective);
        relabel.current();
      },
      () => undefined,
    );
    return () => {
      live = false;
    };
  }, [heat]);

  // Zooming out (selection cleared) restores the whole matrix.
  useEffect(() => {
    const handles = handlesRef.current;
    if (!handles || zoomed) return;
    handles.chart.timeScale().fitContent();
    handles.series.priceScale().applyOptions({ autoScale: true });
    relabel.current();
  }, [zoomed]);

  return (
    <div className="space-y-1">
      <div className="flex">
        <div className="relative w-16 shrink-0 font-mono text-[10px] text-zinc-500" aria-hidden>
          {ticks.map(({ y, tick }) => (
            <span
              key={tick.label}
              className="absolute right-2 -translate-y-1/2 whitespace-nowrap"
              style={{ top: `${y}px` }}
            >
              {tick.label}
            </span>
          ))}
        </div>
        <div className="relative min-w-0 flex-1">
          <div
            ref={containerRef}
            className="h-[260px] w-full cursor-crosshair overflow-hidden rounded-lg"
          />
          {brush && (
            <div
              className="pointer-events-none absolute border border-sky-300 bg-sky-300/15"
              style={{
                left: `${Math.min(brush.x0, brush.x1)}px`,
                top: `${Math.min(brush.y0, brush.y1)}px`,
                width: `${Math.abs(brush.x1 - brush.x0)}px`,
                height: `${Math.abs(brush.y1 - brush.y0)}px`,
              }}
            />
          )}
        </div>
      </div>
      <p className="flex flex-wrap justify-between gap-2 pl-16 font-mono text-[11px] text-zinc-500">
        <span>
          {hover && heat ? describeCell(heat, hover) : 'drag to select and zoom · click a cell'}
        </span>
        <span>renderer: {renderer}</span>
      </p>
    </div>
  );
}

function describeCell(heat: Heatmap, hover: Hover): string {
  const from = heat.startMs + hover.column * heat.columnMs;
  const lo = 2 ** rowLog2(heat, hover.row);
  const hi = 2 ** rowLog2(heat, hover.row + 1);
  const exemplar = heat.exemplars.find((e) => e.column === hover.column && e.row === hover.row);
  const slowest = exemplar ? ` · slowest ${exemplar.service} ${exemplar.name}` : '';
  return `${clock.format(from)} · ${formatLatencyUs(lo)}–${formatLatencyUs(hi)} · ${hover.count} span${
    hover.count === 1 ? '' : 's'
  }${slowest}`;
}
