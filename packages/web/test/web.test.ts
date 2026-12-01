import { describe, expect, it } from 'vitest';
import {
  createTraceparent,
  parseFilterDsl,
  rollupsToLumenTicks,
  RumCollector,
  type RumBeaconEvent,
} from '../src/index.js';

describe('@lumen-pulse/web RUM collector and DSL helpers', () => {
  it('formats W3C traceparent and flushes batched RUM beacons at threshold', async () => {
    const tp = createTraceparent((len) => new Uint8Array(len).fill(0xab));
    expect(tp).toBe('00-abababababababababababababababab-abababababababab-01');

    const sentBatches: (readonly RumBeaconEvent[])[] = [];
    const collector = new RumCollector({
      endpoint: '/v1/rum',
      maxBatchSize: 2,
      transport: {
        send: (_url, batch) => {
          sentBatches.push(batch);
        },
      },
    });

    collector.record({
      timestampMs: 1_000,
      route: '/checkout',
      metric: 'LCP',
      value: 1420,
      errorMessage: null,
    });
    expect(sentBatches).toHaveLength(0);

    collector.record({
      timestampMs: 1_100,
      route: '/checkout',
      metric: 'INP',
      value: 64,
      errorMessage: null,
    });
    expect(sentBatches).toHaveLength(1);
    expect(sentBatches[0]).toHaveLength(2);
  });

  it('parses filter DSL and converts latency rollups for @lumen-ticks/core', () => {
    const spec = parseFilterDsl(
      'service:checkout status:error duration:>150ms "timeout" | limit 20',
    );
    expect(spec).toEqual({
      service: 'checkout',
      status: 'error',
      minDurationMs: 150,
      text: 'timeout',
    });

    const chart = rollupsToLumenTicks([
      {
        bucketStartMs: 20_000,
        service: 'checkout',
        totalCount: 40,
        errorCount: 2,
        p50Ms: 32,
        p95Ms: 290,
        maxMs: 410,
      },
      {
        bucketStartMs: 10_000,
        service: 'checkout',
        totalCount: 35,
        errorCount: 0,
        p50Ms: 24,
        p95Ms: 85,
        maxMs: 110,
      },
    ]);
    expect(chart.p95Series.map((p) => p.value)).toEqual([85, 290]);
  });
});
