import { describe, expect, it } from 'vitest';
import {
  parseLagged,
  parseTailEvent,
  prependCapped,
  type TailEntry,
  tailUrl,
} from '../src/tailEvents.js';

const span = {
  traceId: 't',
  spanId: 's',
  parentSpanId: null,
  service: 'checkout',
  name: 'POST /charge',
  status: 'error',
  startedAtMs: 1,
  durationMs: 0.4,
  attributes: {},
};
const log = {
  timestampMs: 1,
  service: 'checkout',
  severity: 'WARN',
  traceId: null,
  body: 'deadline exceeded',
  attributes: { attempt: 3 },
};

function entries(keys: readonly string[]): TailEntry[] {
  return keys.map((key) => ({ kind: 'log', key, log }));
}

describe('parseTailEvent', () => {
  it('accepts the /api/spans and /api/logs record shapes', () => {
    expect(parseTailEvent('span', JSON.stringify(span), '1')).toEqual({
      kind: 'span',
      key: '1',
      span,
    });
    expect(parseTailEvent('log', JSON.stringify(log), '2')).toEqual({ kind: 'log', key: '2', log });
  });

  it('rejects malformed frames instead of throwing', () => {
    expect(parseTailEvent('span', '{not json', '1')).toBeNull();
    expect(parseTailEvent('span', JSON.stringify(log), '1')).toBeNull();
    expect(parseTailEvent('log', JSON.stringify({ ...log, body: 7 }), '1')).toBeNull();
    expect(parseTailEvent('log', '[]', '1')).toBeNull();
    expect(parseTailEvent('metric', JSON.stringify(span), '1')).toBeNull();
  });

  it('reads lagged counts defensively', () => {
    expect(parseLagged('{"dropped":12}')).toBe(12);
    expect(parseLagged('{"dropped":-1}')).toBe(0);
    expect(parseLagged('nope')).toBe(0);
  });
});

describe('prependCapped', () => {
  it('puts the newest record first and keeps the capacity', () => {
    const current = entries(['b', 'a']);
    expect(prependCapped(current, entries(['c', 'd']), 3).map((e) => e.key)).toEqual([
      'd',
      'c',
      'b',
    ]);
    expect(prependCapped(current, entries(['c', 'd', 'e', 'f']), 3).map((e) => e.key)).toEqual([
      'f',
      'e',
      'd',
    ]);
    expect(prependCapped(current, [])).toBe(current);
  });
});

describe('tailUrl', () => {
  it('encodes the DSL query', () => {
    expect(tailUrl('service:checkout "deadline exceeded"')).toBe(
      '/api/tail?q=service%3Acheckout+%22deadline+exceeded%22',
    );
  });
});
