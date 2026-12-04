import { describe, expect, it } from 'vitest';
import type { HeatmapExemplar, LatencyHeatmap } from '../src/api.js';
import {
  boundsOf,
  cellAt,
  cellRange,
  drill,
  formatLatencyUs,
  latencyTicks,
  rowLog2,
  slowestExemplars,
  toHeatmapGrid,
} from '../src/heatmap.js';

function exemplar(column: number, row: number, durationMs: number): HeatmapExemplar {
  return {
    column,
    row,
    traceId: `t${column}-${row}`,
    spanId: 's',
    service: 'checkout',
    name: 'GET /x',
    status: 'ok',
    startedAtMs: 1_000 + column,
    durationMs,
  };
}

/**
 * 3 columns of 10 s × 4 rows starting at 1.024 ms (row 80 = 2^10 µs). Column 1 has a slow
 * outlier at row 3 and spans at rows 0-1; only the slowest cells of a column carry exemplars,
 * which here leaves out column 2's row 0.
 */
const heat: LatencyHeatmap = {
  startMs: 10_000,
  columnMs: 10_000,
  columns: 3,
  rowsPerOctave: 8,
  rowMin: 80,
  rows: 4,
  // column-major, fastest row first
  counts: [2, 0, 0, 0, 5, 1, 0, 1, 3, 0, 1, 0],
  total: 13,
  exemplars: [
    exemplar(0, 0, 1.05),
    exemplar(1, 0, 1.06),
    exemplar(1, 1, 1.2),
    exemplar(1, 3, 1.9),
    exemplar(2, 2, 1.4),
  ],
};

describe('heatmap grid', () => {
  it('maps rows to log2(µs) prices with empty cells as NaN', () => {
    expect(rowLog2(heat, 0)).toBe(10);
    expect(rowLog2(heat, 4)).toBe(10.5);
    const grid = toHeatmapGrid(heat);
    expect(grid).not.toBeNull();
    expect(grid?.priceStart).toBe(10);
    expect(grid?.priceStep).toBe(0.125);
    expect([...(grid?.time ?? [])]).toEqual([10_000, 20_000, 30_000]);
    expect(grid?.values[0]).toBe(2);
    expect(Number.isNaN(grid?.values[1])).toBe(true);
    expect(toHeatmapGrid({ ...heat, rows: 0, counts: [] })).toBeNull();
  });

  it('formats latencies and picks 1-2-5 or decade ticks', () => {
    expect(
      [420, 1_500, 12_000, 1_200, 999_000, 1_200_000, 150_000_000].map(formatLatencyUs),
    ).toEqual(['420 µs', '1.5 ms', '12 ms', '1.2 ms', '999 ms', '1.2 s', '2.5 min']);
    expect(latencyTicks(10, 13).map((t) => t.label)).toEqual([
      '1.5 ms',
      '2 ms',
      '3 ms',
      '5 ms',
      '7 ms',
    ]);
    expect(latencyTicks(9, 14).map((t) => t.label)).toEqual(['1 ms', '2 ms', '5 ms', '10 ms']);
    expect(latencyTicks(13, 10)).toEqual(latencyTicks(10, 13));
    // 20 doublings: decades only.
    expect(latencyTicks(4, 24).map((t) => t.label)).toEqual([
      '100 µs',
      '1 ms',
      '10 ms',
      '100 ms',
      '1 s',
      '10 s',
    ]);
    expect(latencyTicks(0, 1).map((t) => t.label)).toEqual(['1 µs', '1.5 µs', '2 µs']);
    // A narrow zoom (741 ms-1.6 s) still gets several labels.
    expect(latencyTicks(19.5, 20.6).map((t) => t.label)).toEqual(['1 s', '1.5 s']);
    expect(latencyTicks(Number.NaN, 3)).toEqual([]);
  });
});

describe('heatmap selection', () => {
  it('finds cells under points, clamped to the grid', () => {
    expect(cellAt(heat, { timeMs: 25_000, log2: 10.3 })).toEqual({ column: 1, row: 2 });
    expect(cellAt(heat, { timeMs: 0, log2: 99 })).toEqual({ column: 0, row: 3 });
    expect(cellRange(heat, { timeMs: 39_000, log2: 10.4 }, { timeMs: 11_000, log2: 10.2 })).toEqual(
      { col0: 0, col1: 2, row0: 1, row1: 3 },
    );
    expect(cellAt({ ...heat, rows: 0 }, { timeMs: 1, log2: 1 })).toBeNull();
  });

  it('turns cell ranges into whole-column, whole-row span bounds', () => {
    expect(boundsOf(heat, { col0: 1, col1: 1, row0: 0, row1: 0 })).toEqual({
      fromMs: 20_000,
      toMs: 30_000,
      minUs: 1_024,
      maxUs: Math.ceil(2 ** (81 / 8)),
    });
    // Row 0 of the whole scale also holds sub-microsecond spans.
    expect(boundsOf({ ...heat, rowMin: 0 }, { col0: 0, col1: 0, row0: 0, row1: 7 })).toMatchObject({
      minUs: 0,
      maxUs: 2,
    });
  });

  it('drills into an outlier cluster without a request', () => {
    const outliers = drill(heat, { col0: 0, col1: 2, row0: 2, row1: 3 });
    expect(outliers.count).toBe(2);
    expect(outliers.exact).toBe(true);
    expect(outliers.slowest?.traceId).toBe('t1-3');
    expect(outliers.exemplars.map((e) => e.traceId)).toEqual(['t1-3', 't2-2']);

    // Column 2's highest selected non-empty cell (row 0) has no exemplar: not exact.
    const fast = drill(heat, { col0: 1, col1: 2, row0: 0, row1: 1 });
    expect(fast.count).toBe(9);
    expect(fast.exact).toBe(false);
    expect(fast.slowest).toBeNull();
    expect(fast.exemplars.map((e) => e.traceId)).toEqual(['t1-1', 't1-0']);

    const empty = drill(heat, { col0: 0, col1: 0, row0: 1, row1: 3 });
    expect(empty).toEqual({ count: 0, exemplars: [], slowest: null, exact: false });
  });

  it('lists the slowest exemplars for prefetching', () => {
    expect(slowestExemplars(heat, 2).map((e) => e.traceId)).toEqual(['t1-3', 't2-2']);
  });
});
