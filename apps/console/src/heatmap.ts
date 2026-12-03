import type { HeatmapExemplar, LatencyHeatmap, SpanBounds } from './api.js';

/**
 * Helpers for `GET /api/heatmap` matrices. The chart's price axis is `log2(duration in µs)`, so
 * the uniform grid of latency rows (`rowsPerOctave` per doubling) maps onto a uniform price grid.
 */

/** `log2(µs)` of the lower edge of heatmap row `row`. */
export function rowLog2(heat: LatencyHeatmap, row: number): number {
  return (heat.rowMin + row) / heat.rowsPerOctave;
}

/** What `HeatmapSeriesApi.setData` takes, with empty cells as NaN (drawn transparent). */
export interface HeatmapGrid {
  readonly priceStart: number;
  readonly priceStep: number;
  readonly rows: number;
  readonly time: Float64Array;
  readonly values: Float32Array;
}

/** The chart grid of a heatmap, or null for one without spans. */
export function toHeatmapGrid(heat: LatencyHeatmap): HeatmapGrid | null {
  if (heat.rows === 0 || heat.columns === 0) return null;
  const time = new Float64Array(heat.columns);
  for (let c = 0; c < heat.columns; c += 1) time[c] = heat.startMs + c * heat.columnMs;
  const values = new Float32Array(heat.columns * heat.rows);
  for (let i = 0; i < values.length; i += 1) {
    const count = heat.counts[i] ?? 0;
    values[i] = count > 0 ? count : Number.NaN;
  }
  return {
    priceStart: rowLog2(heat, 0),
    priceStep: 1 / heat.rowsPerOctave,
    rows: heat.rows,
    time,
    values,
  };
}

/** `1.5 µs`, `420 µs`, `1.5 ms`, `12 ms`, `1.2 s`, `2.5 min`. */
export function formatLatencyUs(us: number): string {
  if (us < 10) return `${Number(us.toFixed(1))} µs`;
  if (us < 1_000) return `${Math.round(us)} µs`;
  const ms = us / 1_000;
  if (ms < 10) return `${Number(ms.toFixed(1))} ms`;
  if (ms < 1_000) return `${Math.round(ms)} ms`;
  const s = ms / 1_000;
  if (s < 60) return `${Number(s.toFixed(s < 10 ? 1 : 0))} s`;
  return `${Number((s / 60).toFixed(1))} min`;
}

export interface LatencyTick {
  /** `log2(µs)`, the chart's price. */
  readonly log2: number;
  readonly label: string;
}

/**
 * Axis ticks between `fromLog2` and `toLog2` (`log2(µs)`, either order): 1-1.5-2-3-5-7 steps for
 * a zoomed range of up to three doublings, 1-2-5 up to ten, powers of ten beyond.
 */
export function latencyTicks(fromLog2: number, toLog2: number): LatencyTick[] {
  const lo = Math.min(fromLog2, toLog2);
  const hi = Math.max(fromLog2, toLog2);
  if (!Number.isFinite(lo) || !Number.isFinite(hi)) return [];
  const span = hi - lo;
  const steps = span <= 3 ? [1, 1.5, 2, 3, 5, 7] : span <= 10 ? [1, 2, 5] : [1];
  const ticks: LatencyTick[] = [];
  for (let decade = Math.floor(lo / Math.log2(10)) - 1; ; decade += 1) {
    const base = 10 ** decade;
    if (Math.log2(base) > hi) break;
    for (const step of steps) {
      const us = base * step;
      const log2 = Math.log2(us);
      if (log2 >= lo && log2 <= hi && us >= 1) ticks.push({ log2, label: formatLatencyUs(us) });
    }
  }
  return ticks;
}

/** A rectangle of heatmap cells, inclusive on both ends. */
export interface CellRange {
  readonly col0: number;
  readonly col1: number;
  readonly row0: number;
  readonly row1: number;
}

/** A point of the chart: a time and a `log2(µs)` price. */
export interface ChartPoint {
  readonly timeMs: number;
  readonly log2: number;
}

function clamp(value: number, max: number): number {
  return Math.min(Math.max(value, 0), max);
}

/** The cell under a point, clamped to the grid; null for a heatmap without cells. */
export function cellAt(
  heat: LatencyHeatmap,
  point: ChartPoint,
): { column: number; row: number } | null {
  if (heat.rows === 0 || heat.columns === 0) return null;
  const column = Math.floor((point.timeMs - heat.startMs) / heat.columnMs);
  const row = Math.floor(point.log2 * heat.rowsPerOctave) - heat.rowMin;
  return { column: clamp(column, heat.columns - 1), row: clamp(row, heat.rows - 1) };
}

/** The cells a drag from `a` to `b` covers (either direction), clamped to the grid. */
export function cellRange(heat: LatencyHeatmap, a: ChartPoint, b: ChartPoint): CellRange | null {
  const p = cellAt(heat, a);
  const q = cellAt(heat, b);
  if (!p || !q) return null;
  return {
    col0: Math.min(p.column, q.column),
    col1: Math.max(p.column, q.column),
    row0: Math.min(p.row, q.row),
    row1: Math.max(p.row, q.row),
  };
}

/**
 * `/api/spans` bounds of a cell range: whole columns of time and whole latency rows. Stored
 * durations are whole microseconds, so a row's `[2^(k/8), 2^((k+1)/8))` becomes
 * `[ceil(2^(k/8)), ceil(2^((k+1)/8)))`; the lowest row (k = 0) also holds sub-microsecond spans.
 */
export function boundsOf(heat: LatencyHeatmap, range: CellRange): SpanBounds {
  const lower = heat.rowMin + range.row0;
  return {
    fromMs: heat.startMs + range.col0 * heat.columnMs,
    toMs: heat.startMs + (range.col1 + 1) * heat.columnMs,
    minUs: lower <= 0 ? 0 : Math.ceil(2 ** (lower / heat.rowsPerOctave)),
    maxUs: Math.ceil(2 ** ((heat.rowMin + range.row1 + 1) / heat.rowsPerOctave)),
  };
}

export interface Drill {
  /** Spans in the selection. */
  readonly count: number;
  /** Exemplars inside the selection, slowest first. */
  readonly exemplars: readonly HeatmapExemplar[];
  /** The selection's slowest span, when an exemplar is known to be it (see `exact`). */
  readonly slowest: HeatmapExemplar | null;
  /**
   * Whether `slowest` is the slowest span of the selection: true when, in every column, the
   * selection's highest non-empty cell has an exemplar (the server sends them for each column's
   * slowest cells, so an outlier cluster always qualifies).
   */
  readonly exact: boolean;
}

/** Counts and exemplars of a selection, computed without a request. */
export function drill(heat: LatencyHeatmap, range: CellRange): Drill {
  const exemplarAt = new Map<number, HeatmapExemplar>();
  for (const e of heat.exemplars) exemplarAt.set(e.column * heat.rows + e.row, e);
  let count = 0;
  let exact = true;
  for (let c = range.col0; c <= range.col1; c += 1) {
    let top = -1;
    for (let r = range.row0; r <= range.row1; r += 1) {
      const n = heat.counts[c * heat.rows + r] ?? 0;
      count += n;
      if (n > 0) top = r;
    }
    if (top >= 0 && !exemplarAt.has(c * heat.rows + top)) exact = false;
  }
  const exemplars = heat.exemplars
    .filter(
      (e) =>
        e.column >= range.col0 &&
        e.column <= range.col1 &&
        e.row >= range.row0 &&
        e.row <= range.row1,
    )
    .toSorted((a, b) => b.durationMs - a.durationMs || b.startedAtMs - a.startedAtMs);
  const first = exemplars[0] ?? null;
  return { count, exemplars, slowest: exact ? first : null, exact: exact && first !== null };
}

/** The `n` slowest exemplars of the whole heatmap, slowest first (the console prefetches them). */
export function slowestExemplars(heat: LatencyHeatmap, n: number): readonly HeatmapExemplar[] {
  return heat.exemplars.toSorted((a, b) => b.durationMs - a.durationMs).slice(0, n);
}
