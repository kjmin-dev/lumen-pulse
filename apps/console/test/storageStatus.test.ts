import { describe, expect, it } from 'vitest';
import { describeDisk, formatBytes } from '../src/StorageStatus.js';

describe('StorageStatus', () => {
  it('formats decimal units like --max-disk-gb', () => {
    expect(formatBytes(20_000_000_000)).toBe('20.0 GB');
    expect(formatBytes(150_400_000)).toBe('150 MB');
    expect(formatBytes(4_096)).toBe('5 kB');
  });

  it('shows the limit only when there is one', () => {
    const usage = { usedBytes: 1_500_000_000, freeBytes: 0 };
    expect(describeDisk({ ...usage, maxBytes: null })).toBe('1.5 GB on disk');
    expect(describeDisk({ ...usage, maxBytes: 20e9 })).toBe('1.5 GB of 20.0 GB');
  });
});
