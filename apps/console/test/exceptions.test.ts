import { describe, expect, it } from 'vitest';
import {
  extractException,
  formatBytes,
  formatFrameLocation,
  inferUrlPathFromMapFile,
} from '../src/exceptions.js';

describe('console exception helpers', () => {
  it('extracts structured symbolicated exception details from log attributes', () => {
    expect(extractException({ attempt: 2 })).toBeNull();

    const details = extractException({
      'lumen.kind': 'exception',
      'exception.source': 'sentry',
      'exception.type': 'RangeError',
      'exception.value': 'discount exceeds 100%',
      'exception.release': 'web@1.0.0',
      'exception.route': '/checkout',
      'exception.symbolicated': true,
      'exception.frames': [
        {
          function: 'applyDiscount',
          filename: 'src/pricing.ts',
          lineno: 3,
          colno: 5,
          symbolicated: true,
          rawFilename: 'https://shop.example.com/assets/index-abc.js',
          rawLineno: 1,
          rawColno: 42,
          preContext: ['  if (pct > 100) {'],
          contextLine: "    throw new RangeError('discount exceeds 100%');",
          postContext: ['  }'],
        },
      ],
    });

    expect(details).not.toBeNull();
    expect(details?.source).toBe('sentry');
    expect(details?.symbolicated).toBe(true);
    expect(details?.frames).toHaveLength(1);
    expect(details?.frames[0]?.filename).toBe('src/pricing.ts');
    expect(details?.frames[0]?.contextLine).toContain('RangeError');
  });

  it('formats frame locations, byte sizes, and inferred map URL paths', () => {
    expect(formatFrameLocation('src/pricing.ts', 3, 5)).toBe('src/pricing.ts:3:5');
    expect(formatFrameLocation('src/pricing.ts', 3, null)).toBe('src/pricing.ts:3');
    expect(formatFrameLocation('src/pricing.ts', null, null)).toBe('src/pricing.ts');

    expect(formatBytes(512)).toBe('512 B');
    expect(formatBytes(2048)).toBe('2.0 KB');
    expect(formatBytes(2 * 1024 * 1024)).toBe('2.00 MB');

    expect(inferUrlPathFromMapFile('index-abc123.js.map')).toBe('/assets/index-abc123.js');
    expect(inferUrlPathFromMapFile('assets/vendor.js.map')).toBe('/assets/vendor.js');
  });
});
