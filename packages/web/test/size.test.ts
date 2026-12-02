import { existsSync, readFileSync } from 'node:fs';
import { gzipSync } from 'node:zlib';
import { describe, expect, it } from 'vitest';

/** `docs/design.md` §5 browser SDK size gate. */
const GATE_BYTES = 3 * 1024;
const bundle = new URL('../dist/index.js', import.meta.url);

describe('@lumen-pulse/web bundle size gate', () => {
  it('ships the built ESM bundle under 3 KB gzip', () => {
    expect(existsSync(bundle), 'run `pnpm --filter @lumen-pulse/web build` first').toBe(true);
    const gzipped = gzipSync(readFileSync(bundle), { level: 9 }).byteLength;
    expect(gzipped).toBeLessThanOrEqual(GATE_BYTES);
  });
});
