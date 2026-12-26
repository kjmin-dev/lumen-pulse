// Usage: node src/backup.ts
//
// Backs a running `lumen-pulse serve` up to a real S3-compatible server that verifies every
// Signature Version 4 request (versitygw, over a temporary directory), restores the backup into a
// new database, and requires both servers to answer queries identically.
import { execFile, spawn, type ChildProcess } from 'node:child_process';
import { deepStrictEqual, match, ok, strictEqual } from 'node:assert/strict';
import { once } from 'node:events';
import { mkdir, mkdtemp, readdir, rm } from 'node:fs/promises';
import { createServer, type AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { setTimeout as sleep } from 'node:timers/promises';
import { promisify } from 'node:util';

const run = promisify(execFile);
const bin =
  process.env['LUMEN_PULSE_BIN'] ??
  join(resolve(import.meta.dirname, '../../../..'), 'target/release/lumen-pulse');
const credentials = { AWS_ACCESS_KEY_ID: 'e2e-access', AWS_SECRET_ACCESS_KEY: 'e2e-secret' };
const url = 's3://telemetry/pulse/prod';

interface Stats {
  readonly spans: number;
  readonly disk: { readonly usedBytes: number; readonly maxBytes: number | null };
  readonly backup: {
    readonly lastSuccessMs: number | null;
    readonly lastError: string | null;
    readonly segments: number;
  } | null;
}

const children: ChildProcess[] = [];

async function freePort(): Promise<number> {
  const probe = createServer().listen(0, '127.0.0.1');
  await once(probe, 'listening');
  const { port } = probe.address() as AddressInfo;
  probe.close();
  await once(probe, 'close');
  return port;
}

async function until<T>(what: string, probe: () => Promise<T | undefined>): Promise<T> {
  const deadline = Date.now() + 30_000;
  for (;;) {
    // oxlint-disable-next-line no-await-in-loop -- polling
    const found = await probe();
    if (found !== undefined) return found;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    // oxlint-disable-next-line no-await-in-loop -- polling
    await sleep(100);
  }
}

async function startS3(root: string): Promise<string> {
  const address = `127.0.0.1:${await freePort()}`;
  const { AWS_ACCESS_KEY_ID: access, AWS_SECRET_ACCESS_KEY: secret } = credentials;
  children.push(
    spawn(
      'versitygw',
      ['--access', access, '--secret', secret, '--port', address, '--quiet', 'posix', root],
      { stdio: ['ignore', 'ignore', 'inherit'] },
    ),
  );
  const endpoint = `http://${address}`;
  await until('the S3 server', async () => {
    const response = await fetch(endpoint).catch(() => undefined);
    return response && true;
  });
  return endpoint;
}

async function serve(
  args: readonly string[],
): Promise<{ base: string; stop: () => Promise<void> }> {
  const server = spawn(
    bin,
    ['serve', '--listen', '127.0.0.1:0', '--retention-hours', '0', ...args],
    { stdio: ['ignore', 'pipe', 'inherit'], env: { ...process.env, ...credentials } },
  );
  children.push(server);
  const lines = createInterface({ input: server.stdout });
  const [banner] = (await once(lines, 'line')) as [string];
  const base = /listening on (http:\/\/\S+)/.exec(banner)?.[1];
  ok(base, `unexpected server banner: ${banner}`);
  return {
    base,
    stop: async () => {
      server.kill('SIGINT');
      await once(server, 'exit');
    },
  };
}

async function get<T>(target: string): Promise<T> {
  const response = await fetch(target);
  strictEqual(response.status, 200, target);
  return (await response.json()) as T;
}

async function post(target: string, body: unknown): Promise<void> {
  const response = await fetch(target, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body),
  });
  ok(response.ok, `${target}: ${response.status} ${await response.text()}`);
}

const COUNT = 200;

async function ingest(base: string, round: number): Promise<void> {
  const startedAtMs = 1_764_590_000_000 + round * 60_000;
  const items = Array.from({ length: COUNT }, (_, i) => i);
  await post(
    `${base}/v1/traces`,
    items.map((i) => ({
      traceId: `trace-${round}-${i % 20}`,
      spanId: `span-${i}`,
      service: 'checkout',
      name: `POST /charge/${i % 7}`,
      status: i % 9 === 0 ? 'error' : 'ok',
      startedAtMs: startedAtMs + i,
      durationMs: i / 8,
      attributes: { round, i },
    })),
  );
  await post(
    `${base}/v1/logs`,
    items.map((i) => ({
      timestampMs: startedAtMs + i,
      service: 'checkout',
      severity: 'error',
      traceId: `trace-${round}-${i % 20}`,
      body: `card declined in round ${round}`,
      attributes: { i },
    })),
  );
  await post(`${base}/v1/rum`, [
    { timestampMs: startedAtMs, route: '/cart', metric: 'LCP', value: 1234.5 },
  ]);
}

/** Waits for a backup run that started after this call, and for `segments` uploads in total. */
async function backedUp(base: string, segments: number): Promise<Stats> {
  const since = Date.now();
  return until(`${segments} segments`, async () => {
    const stats = await get<Stats>(`${base}/api/stats`);
    strictEqual(stats.backup?.lastError ?? null, null);
    const done = (stats.backup?.lastSuccessMs ?? 0) > since;
    return done && (stats.backup?.segments ?? 0) >= segments ? stats : undefined;
  });
}

async function answers(base: string): Promise<unknown> {
  const query = (path: string, q: string) =>
    get(`${base}${path}?q=${encodeURIComponent(`${q} | limit 1000`)}`);
  return Promise.all([
    query('/api/spans', ''),
    query('/api/spans', 'status:error duration:>5ms'),
    query('/api/logs', '"card declined"'),
    query('/api/logs', '"round 2"'),
    get(`${base}/api/traces/trace-1-3`),
    get(`${base}/api/rollups?combined=true`),
  ]);
}

const work = await mkdtemp(join(tmpdir(), 'lumen-pulse-backup-e2e-'));
try {
  const root = join(work, 's3');
  await mkdir(join(root, 'telemetry'), { recursive: true });
  const endpoint = await startS3(root);
  const service = ['--backup-endpoint', endpoint, '--backup-region', 'us-east-1'];
  const env = { ...process.env, ...credentials };
  const database = join(work, 'pulse.db');

  const original = await serve([
    '--db',
    database,
    '--max-disk-gb',
    '1',
    '--backup-url',
    url,
    '--backup-interval-secs',
    '1',
    ...service,
  ]);
  await ingest(original.base, 1);
  await post(`${original.base}/api/sourcemaps?release=web%401.0&urlPath=/assets/app.js`, {
    version: 3,
    sources: ['app.ts'],
    sourcesContent: ['throw new Error()'],
    names: [],
    mappings: 'AAAA',
  });
  const first = await backedUp(original.base, 1);
  strictEqual(first.disk.maxBytes, 1_000_000_000);
  ok(first.disk.usedBytes > 0);
  await ingest(original.base, 2);
  await backedUp(original.base, (first.backup?.segments ?? 0) + 1);
  console.log('PASS serve uploads increments');

  // One more round after the server's last run, for the one-shot command to pick up.
  const expected = await (async () => {
    await original.stop();
    const offline = await serve(['--db', database]);
    await ingest(offline.base, 3);
    const result = await answers(offline.base);
    await offline.stop();
    return result;
  })();
  const backup = await run(bin, ['backup', database, url, ...service], { env });
  strictEqual((JSON.parse(backup.stdout) as { segments: number }).segments, 1);
  const again = await run(bin, ['backup', database, url, ...service], { env });
  strictEqual((JSON.parse(again.stdout) as { segments: number }).segments, 0);
  console.log('PASS backup continues where serve stopped');

  const restoredPath = join(work, 'restored.db');
  const restore = await run(bin, ['restore', url, restoredPath, ...service], { env });
  deepStrictEqual(JSON.parse(restore.stdout), {
    spans: 3 * COUNT,
    logs: 3 * COUNT,
    rumEvents: 3,
    sourcemaps: 1,
  });
  const restored = await serve(['--db', restoredPath]);
  deepStrictEqual(await answers(restored.base), expected);
  await restored.stop();
  console.log('PASS the restored database answers identically');

  // The server really checks signatures, and failures say why.
  const refused = await run(bin, ['restore', url, join(work, 'x.db'), ...service], {
    env: { ...env, AWS_SECRET_ACCESS_KEY: 'wrong' },
  }).then(
    () => 'succeeded',
    (error: unknown) => (error as { stderr: string }).stderr,
  );
  match(refused, /403 \(SignatureDoesNotMatch/);
  ok(!(await readdir(work)).some((name) => name.startsWith('x.db') || name.startsWith('.lumen')));
  console.log('PASS wrong credentials are refused');
} finally {
  for (const child of children) child.kill('SIGKILL');
  await rm(work, { recursive: true, force: true });
}
