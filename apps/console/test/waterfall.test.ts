import { describe, expect, it } from 'vitest';
import type { SpanRecord } from '../src/api.js';
import {
  buildWaterfall,
  formatDuration,
  formatOffset,
  keyed,
  spanDurationMs,
} from '../src/waterfall.js';

function span(
  spanId: string,
  parentSpanId: string | null,
  startedAtMs: number,
  durationMs: number,
  attributes: SpanRecord['attributes'] = {},
): SpanRecord {
  return {
    traceId: 't',
    spanId,
    parentSpanId,
    service: 'checkout',
    name: spanId,
    status: 'ok',
    startedAtMs,
    durationMs,
    attributes,
  };
}

describe('buildWaterfall', () => {
  it('orders spans depth-first with children by start time', () => {
    const { rows, startMs, totalMs } = buildWaterfall([
      span('late-child', 'root', 1_060, 20),
      span('grandchild', 'early-child', 1_015, 5),
      span('root', null, 1_000, 100),
      span('early-child', 'root', 1_010, 30),
    ]);
    expect(rows.map((r) => [r.span.spanId, r.depth])).toEqual([
      ['root', 0],
      ['early-child', 1],
      ['grandchild', 2],
      ['late-child', 1],
    ]);
    expect(startMs).toBe(1_000);
    expect(totalMs).toBe(100);
    expect(rows[1]?.left).toBeCloseTo(0.1);
    expect(rows[1]?.width).toBeCloseTo(0.3);
  });

  it('keeps orphans and cycles without dropping or repeating spans', () => {
    const { rows } = buildWaterfall([
      span('orphan', 'missing-parent', 5, 1),
      span('a', 'b', 1, 1),
      span('b', 'a', 2, 1),
      span('self', 'self', 3, 1),
    ]);
    expect(rows.map((r) => r.span.spanId).toSorted()).toEqual(['a', 'b', 'orphan', 'self']);
    expect(rows.find((r) => r.span.spanId === 'orphan')?.orphan).toBe(true);
  });

  it('prefers nanosecond OTLP durations and gives zero-length spans a visible bar', () => {
    const precise = span('p', null, 0, 0, { 'otel.duration_ns': 400_000 });
    expect(spanDurationMs(precise)).toBeCloseTo(0.4);
    const { rows } = buildWaterfall([precise, span('long', null, 0, 1_000)]);
    expect(rows.every((r) => r.width > 0)).toBe(true);
    expect(buildWaterfall([]).rows).toEqual([]);

    // Sub-millisecond traces report their real length instead of a 1 ms floor.
    const fast = buildWaterfall([span('only', null, 5, 0.42)]);
    expect(fast.totalMs).toBeCloseTo(0.42);
    expect(fast.rows[0]?.width).toBeCloseTo(1);
    const instant = buildWaterfall([span('zero', null, 5, 0)]);
    expect(instant.totalMs).toBe(0);
    expect(instant.rows[0]?.width).toBeGreaterThan(0);
  });
});

describe('formatDuration', () => {
  it('scales units', () => {
    expect(formatDuration(0)).toBe('0 ms');
    expect(formatDuration(0.4)).toBe('400 µs');
    expect(formatDuration(4.25)).toBe('4.3 ms');
    expect(formatDuration(412)).toBe('412 ms');
    expect(formatDuration(1_250)).toBe('1.25 s');
    expect(formatOffset(12)).toBe('+12 ms');
    expect(formatOffset(-0.4)).toBe('-400 µs');
  });
});

describe('keyed', () => {
  it('suffixes repeated content keys so duplicate rows stay unique', () => {
    expect(keyed(['a', 'b', 'a', 'a'], (s) => s).map(([key]) => key)).toEqual([
      'a',
      'b',
      'a#1',
      'a#2',
    ]);
  });
});
