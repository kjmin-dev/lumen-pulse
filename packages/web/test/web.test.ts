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

describe('RumCollector default transport', () => {
  it('falls back to keepalive fetch when sendBeacon refuses the payload', async () => {
    const beaconCalls: string[] = [];
    const fetchCalls: { url: string; init: RequestInit | undefined }[] = [];
    const originalNavigator = globalThis.navigator;
    const originalFetch = globalThis.fetch;
    Object.defineProperty(globalThis, 'navigator', {
      configurable: true,
      value: {
        sendBeacon: (url: string) => {
          beaconCalls.push(url);
          return false;
        },
      },
    });
    globalThis.fetch = (async (url: string | URL | Request, init?: RequestInit) => {
      fetchCalls.push({ url: String(url), init });
      return new Response(null, { status: 202 });
    }) as typeof fetch;
    try {
      const collector = new RumCollector({ endpoint: '/v1/rum', maxBatchSize: 5 });
      collector.record({
        timestampMs: 1,
        route: '/',
        metric: 'CLS',
        value: 0.02,
        errorMessage: null,
      });
      expect(await collector.flush()).toBe(1);
      expect(beaconCalls).toEqual(['/v1/rum']);
      expect(fetchCalls).toHaveLength(1);
      expect(fetchCalls[0]?.init?.keepalive).toBe(true);
      expect(JSON.parse(String(fetchCalls[0]?.init?.body))).toEqual([
        { timestampMs: 1, route: '/', metric: 'CLS', value: 0.02, errorMessage: null },
      ]);
    } finally {
      Object.defineProperty(globalThis, 'navigator', {
        configurable: true,
        value: originalNavigator,
      });
      globalThis.fetch = originalFetch;
    }
  });
});

describe('RumCollector exception capture and global handlers', () => {
  it('captures Error stack, release, service, and traceId', async () => {
    const sent: (readonly RumBeaconEvent[])[] = [];
    const collector = new RumCollector({
      endpoint: '/v1/rum',
      release: 'web@1.2.3',
      service: 'checkout-web',
      route: () => '/checkout',
      transport: {
        send: (_url, batch) => {
          sent.push(batch);
        },
      },
    });
    const err = new RangeError('discount exceeds 100%');
    collector.captureException(err, { traceId: '0af7651916cd43dd8448eb211c80319c' });
    expect(collector.pendingCount()).toBe(1);
    await collector.flush();
    expect(sent).toHaveLength(1);
    const beacon = sent[0]?.[0];
    expect(beacon?.metric).toBe('JS_ERROR');
    expect(beacon?.route).toBe('/checkout');
    expect(beacon?.release).toBe('web@1.2.3');
    expect(beacon?.service).toBe('checkout-web');
    expect(beacon?.traceId).toBe('0af7651916cd43dd8448eb211c80319c');
    expect(beacon?.errorMessage).toBe('RangeError: discount exceeds 100%');
    expect(beacon?.errorStack).toContain('discount exceeds 100%');
  });

  it('installs and cleans up error and unhandledrejection listeners', () => {
    const sent: RumBeaconEvent[] = [];
    const listeners = new Map<string, Set<(ev: unknown) => void>>();
    const target = {
      addEventListener(type: string, fn: (ev: unknown) => void) {
        let set = listeners.get(type);
        if (!set) {
          set = new Set();
          listeners.set(type, set);
        }
        set.add(fn);
      },
      removeEventListener(type: string, fn: (ev: unknown) => void) {
        listeners.get(type)?.delete(fn);
      },
    };
    const emit = (type: string, ev: unknown) => {
      for (const fn of listeners.get(type) ?? []) fn(ev);
    };

    const collector = new RumCollector({
      endpoint: '/v1/rum',
      release: 'web@2.0.0',
      transport: {
        send: (_url, batch) => {
          sent.push(...batch);
        },
      },
    });

    const uninstall = collector.installErrorHandlers(target);
    emit('error', {
      message: 'Script error',
      filename: 'https://shop.example.com/assets/index-abc.js',
      lineno: 1,
      colno: 42,
    });
    emit('unhandledrejection', { reason: new TypeError('boom') });
    expect(sent).toHaveLength(2);
    expect(sent[0]?.errorStack).toContain('https://shop.example.com/assets/index-abc.js:1:42');
    expect(sent[1]?.errorMessage).toBe('TypeError: boom');

    uninstall();
    emit('unhandledrejection', { reason: 'after uninstall' });
    expect(sent).toHaveLength(2);
  });
});
