// Usage: node src/run.ts [--only=node,go,rust]
//
// Starts `lumen-pulse serve` (LUMEN_PULSE_BIN, default target/release/lumen-pulse) on a free
// port, then for every exporter variant: subscribes to `/api/tail?q=service:<name>`, runs an
// official OpenTelemetry SDK program that exports a 3-level trace plus span-correlated logs to
// OTEL_EXPORTER_OTLP_ENDPOINT, and verifies the stored trace tree, the query API, and the live
// tail. Exits non-zero if any variant fails.
//
// Every SDK is covered uncompressed, gzip, and zstd (the Node and Go exporters have no native
// zstd option, so their zstd variants compress the SDK-serialized request in a custom
// transport; see node-exporter.ts and ../../go/main.go).
import { execFile, spawn } from 'node:child_process';
import { mkdtemp } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { promisify } from 'node:util';
import { parseExportedTrace, TailRecorder, verifyStoredTrace, verifyTail } from './verify.ts';
import { verifyViteSourcemapAndSentry } from './vite-sourcemap.ts';

const run = promisify(execFile);
const here = import.meta.dirname;
const repo = resolve(here, '../../../..');
const sdkDir = resolve(here, '../..');

interface Variant {
  readonly sdk: 'node' | 'go' | 'rust';
  readonly label: string;
  readonly service: string;
  readonly command: string;
  readonly args: readonly string[];
}

const only = new Set(
  (
    process.argv.find((a) => a.startsWith('--only='))?.slice('--only='.length) ??
    'node,go,rust,vite'
  )
    .split(',')
    .filter(Boolean),
);

async function startServer(): Promise<{ base: string; stop: () => void }> {
  const bin = process.env['LUMEN_PULSE_BIN'] ?? join(repo, 'target/release/lumen-pulse');
  const server = spawn(
    bin,
    ['serve', '--db', ':memory:', '--listen', '127.0.0.1:0', '--retention-hours', '0'],
    { stdio: ['ignore', 'pipe', 'inherit'] },
  );
  const lines = createInterface({ input: server.stdout });
  const banner = await new Promise<string>((resolveBanner, reject) => {
    server.once('error', reject);
    server.once('exit', (code) => reject(new Error(`lumen-pulse exited early (${code})`)));
    lines.once('line', resolveBanner);
  });
  const base = /listening on (http:\/\/\S+)/.exec(banner)?.[1];
  if (!base) throw new Error(`unexpected server banner: ${banner}`);
  return { base, stop: () => server.kill() };
}

async function buildGoExporter(): Promise<string> {
  const out = join(await mkdtemp(join(tmpdir(), 'lumen-pulse-e2e-')), 'sdk-e2e-go');
  console.error('building Go exporter…');
  await run('go', ['build', '-o', out, '.'], { cwd: join(sdkDir, 'go') });
  return out;
}

async function buildRustExporter(): Promise<string> {
  const manifest = join(sdkDir, 'rust/Cargo.toml');
  console.error('building Rust exporter…');
  await run('cargo', ['build', '--release', '--locked', '--manifest-path', manifest], {
    maxBuffer: 64 << 20,
  });
  return join(sdkDir, 'rust/target/release/sdk-e2e-rust');
}

async function buildVariants(): Promise<Variant[]> {
  const variants: Variant[] = [];
  const [goBin, rustBin] = await Promise.all([
    only.has('go') ? buildGoExporter() : undefined,
    only.has('rust') ? buildRustExporter() : undefined,
  ]);
  if (only.has('node')) {
    for (const mode of ['proto', 'json', 'proto-gzip', 'json-gzip', 'proto-zstd', 'json-zstd']) {
      variants.push({
        sdk: 'node',
        label: `Node.js ${mode}`,
        service: `e2e-node-${mode}`,
        command: process.execPath,
        args: [join(here, 'node-exporter.ts'), mode],
      });
    }
  }
  if (goBin) {
    for (const [mode, service] of [
      ['plain', 'e2e-go'],
      ['gzip', 'e2e-go-gzip'],
      ['zstd', 'e2e-go-zstd'],
    ] as const) {
      variants.push({ sdk: 'go', label: `Go ${mode}`, service, command: goBin, args: [mode] });
    }
  }
  if (rustBin) {
    for (const mode of ['proto', 'json', 'proto-gzip', 'json-gzip', 'proto-zstd']) {
      variants.push({
        sdk: 'rust',
        label: `Rust ${mode}`,
        service: `e2e-rust-${mode}`,
        command: rustBin,
        args: [mode],
      });
    }
  }
  return variants;
}

async function check(base: string, variant: Variant): Promise<string[]> {
  const tail = new TailRecorder(base, `service:${variant.service}`);
  await tail.ready;
  const { stdout } = await run(variant.command, [...variant.args], {
    env: { ...process.env, OTEL_EXPORTER_OTLP_ENDPOINT: base },
    timeout: 60_000,
  });
  const ids = parseExportedTrace(stdout);
  if (ids.service !== variant.service) {
    return [`exporter reported service ${ids.service}, expected ${variant.service}`];
  }
  await tail.close(() => tail.spans.length >= 3 && tail.logs.length >= ids.expectLogs, 5_000);
  return [...(await verifyStoredTrace(base, ids)), ...verifyTail(tail, ids)];
}

const { base, stop } = await startServer();
let failed = 0;
try {
  const variants = await buildVariants();
  const runVite = only.has('vite');
  if (variants.length === 0 && !runVite) throw new Error('no variants selected');
  let total = variants.length + (runVite ? 1 : 0);
  for (const variant of variants) {
    let problems: string[];
    try {
      // oxlint-disable-next-line no-await-in-loop -- variants share one server and run in order
      problems = await check(base, variant);
    } catch (error) {
      problems = [error instanceof Error ? error.message : String(error)];
    }
    if (problems.length === 0) {
      console.log(`PASS ${variant.label}`);
    } else {
      failed += 1;
      console.log(`FAIL ${variant.label}\n  - ${problems.join('\n  - ')}`);
    }
  }
  if (runVite) {
    let problems: string[];
    try {
      problems = await verifyViteSourcemapAndSentry(base);
    } catch (error) {
      problems = [error instanceof Error ? error.message : String(error)];
    }
    if (problems.length === 0) {
      console.log('PASS Vite production source-map + RUM & Sentry bridge');
    } else {
      failed += 1;
      console.log(
        `FAIL Vite production source-map + RUM & Sentry bridge\n  - ${problems.join('\n  - ')}`,
      );
    }
  }
  console.log(`${total - failed}/${total} E2E variants passed`);
} finally {
  stop();
}
process.exitCode = failed > 0 ? 1 : 0;
