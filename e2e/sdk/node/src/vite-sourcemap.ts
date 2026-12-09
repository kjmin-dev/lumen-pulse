// End-to-end Milestone 5 verification:
// Builds a real minified Vite 8 production bundle from multi-file TypeScript with `sourcemap: true`,
// executes the minified bundle in Node.js to capture a real minified V8 stack trace, uploads the
// generated `.js.map` to `POST /api/sourcemaps`, and sends the minified error through BOTH:
//   1. `@lumen-pulse/web` `RumCollector.captureException` -> `POST /v1/rum`
//   2. A gzipped Sentry envelope (`X-Sentry-Auth`) -> `POST /api/e2e-vite-sentry/envelope/`
// Verifies via `/api/logs`, `/api/traces/{traceId}`, `/api/tail`, and `/api/symbolicate` that
// every frame symbolicates locally back to the original TypeScript file, line, and source line.

import { randomBytes } from 'node:crypto';
import { mkdir, mkdtemp, readdir, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { gzipSync } from 'node:zlib';
import { RumCollector } from '@lumen-pulse/web';
import { build as viteBuild } from 'vite';
import { TailRecorder } from './verify.ts';

interface SymbolicatedFrameJson {
  readonly function?: string | null;
  readonly filename: string;
  readonly lineno?: number | null;
  readonly colno?: number | null;
  readonly symbolicated: boolean;
  readonly contextLine?: string | null;
}

interface LogRowJson {
  readonly service: string;
  readonly severity: string;
  readonly traceId: string | null;
  readonly body: string;
  readonly attributes: Record<string, unknown>;
}

const PRICING_TS = `export function applyDiscount(price: number, percent: number): number {
  if (percent > 100) {
    throw new RangeError(\`discount \${percent}% exceeds 100%\`);
  }
  return price * (1 - percent / 100);
}
`;

const ENTRY_TS = `import { applyDiscount } from './pricing.ts';

export function submitOrder(amount: number, couponPercent: number): number {
  return applyDiscount(amount, couponPercent);
}
`;

function parseFirstFrameLocation(
  stack: string,
): { filename: string; lineno: number; colno: number } | null {
  for (const line of stack.split('\n')) {
    const match = /\(?([^\s()]+):(\d+):(\d+)\)?\s*$/.exec(line.trim());
    if (match?.[1] && match[2] && match[3]) {
      return { filename: match[1], lineno: Number(match[2]), colno: Number(match[3]) };
    }
  }
  return null;
}

function assertSymbolicatedFrame(
  label: string,
  frames: readonly SymbolicatedFrameJson[],
  problems: string[],
): void {
  const top = frames.find((f) => f.symbolicated && f.filename.endsWith('pricing.ts'));
  if (!top) {
    problems.push(
      `${label}: expected a symbolicated pricing.ts frame, got ${JSON.stringify(frames.slice(0, 3))}`,
    );
    return;
  }
  if (top.lineno !== 3) {
    problems.push(`${label}: expected pricing.ts line 3, got ${String(top.lineno)}`);
  }
  if (!top.contextLine?.includes('RangeError')) {
    problems.push(
      `${label}: expected contextLine containing RangeError, got ${String(top.contextLine)}`,
    );
  }
}

export async function verifyViteSourcemapAndSentry(base: string): Promise<string[]> {
  const problems: string[] = [];
  const workDir = await mkdtemp(join(tmpdir(), 'lumen-pulse-vite-e2e-'));
  try {
    const srcDir = join(workDir, 'src');
    await mkdir(srcDir, { recursive: true });
    await writeFile(join(srcDir, 'pricing.ts'), PRICING_TS);
    await writeFile(join(srcDir, 'entry.ts'), ENTRY_TS);

    await viteBuild({
      root: workDir,
      logLevel: 'silent',
      build: {
        outDir: 'dist',
        sourcemap: true,
        minify: true,
        lib: {
          entry: join(srcDir, 'entry.ts'),
          formats: ['es'],
          fileName: () => 'assets/checkout-bundle.js',
        },
      },
    });

    const assetsDir = join(workDir, 'dist/assets');
    const files = await readdir(assetsDir);
    const jsFile = files.find((f) => f.endsWith('.js'));
    const mapFile = files.find((f) => f.endsWith('.js.map'));
    if (!jsFile || !mapFile) {
      return [`vite build did not emit .js and .js.map in ${assetsDir}: ${files.join(', ')}`];
    }

    const bundlePath = join(assetsDir, jsFile);
    const mapBytes = await readFile(join(assetsDir, mapFile));

    // Execute the real minified Vite production bundle to capture a real V8 minified stack trace.
    const mod = (await import(pathToFileURL(bundlePath).href)) as {
      submitOrder: (amount: number, couponPercent: number) => number;
    };
    let caught: Error | null = null;
    try {
      mod.submitOrder(100, 150);
    } catch (error) {
      caught = error instanceof Error ? error : new Error(String(error));
    }
    if (!caught?.stack) {
      return ['minified Vite bundle did not throw an Error with stack'];
    }
    const minifiedLoc = parseFirstFrameLocation(caught.stack);
    if (!minifiedLoc || !minifiedLoc.filename.endsWith(jsFile)) {
      problems.push(`expected minified bundle frame ending in ${jsFile}, got ${caught.stack}`);
    }

    // 1. Upload the Vite-generated `.js.map` locally to `POST /api/sourcemaps`.
    const release = 'vite-e2e@1.0.0';
    const urlPath = `/assets/${jsFile}`;
    const uploadRes = await fetch(
      `${base}/api/sourcemaps?${new URLSearchParams({ release, urlPath })}`,
      {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'content-encoding': 'gzip' },
        body: gzipSync(mapBytes),
      },
    );
    if (uploadRes.status !== 201) {
      return [`POST /api/sourcemaps returned ${uploadRes.status}: ${await uploadRes.text()}`];
    }

    // 2. Verify direct `POST /api/symbolicate` against the real minified stack.
    const symRes = await fetch(`${base}/api/symbolicate`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ release, stack: caught.stack }),
    });
    if (!symRes.ok) {
      problems.push(`POST /api/symbolicate returned ${symRes.status}`);
    } else {
      const symJson = (await symRes.json()) as { frames: SymbolicatedFrameJson[] };
      assertSymbolicatedFrame('POST /api/symbolicate', symJson.frames, problems);
    }

    // 3. Send the real minified error through `@lumen-pulse/web` `RumCollector.captureException`.
    const rumTraceId = randomBytes(16).toString('hex');
    const rumTail = new TailRecorder(base, 'service:e2e-vite-rum');
    await rumTail.ready;
    const collector = new RumCollector({
      endpoint: `${base}/v1/rum`,
      release,
      service: 'e2e-vite-rum',
      route: () => '/checkout',
    });
    collector.captureException(caught, { traceId: rumTraceId });
    await collector.flush();
    await rumTail.close(() => rumTail.logs.length >= 1, 5_000);
    if (rumTail.logs.length < 1) {
      problems.push('RUM exception was not streamed on /api/tail');
    }

    const rumLogsRes = await fetch(
      `${base}/api/logs?${new URLSearchParams({ q: 'service:e2e-vite-rum pricing.ts' })}`,
    );
    const rumLogs = ((await rumLogsRes.json()) as { logs: LogRowJson[] }).logs;
    if (rumLogs.length !== 1) {
      problems.push(`expected 1 FTS5-matched RUM exception log, got ${rumLogs.length}`);
    } else {
      const frames = rumLogs[0]?.attributes['exception.frames'] as SymbolicatedFrameJson[];
      assertSymbolicatedFrame('RUM /v1/rum', frames ?? [], problems);
      if (rumLogs[0]?.traceId !== rumTraceId) {
        problems.push(`RUM log traceId mismatch: ${String(rumLogs[0]?.traceId)}`);
      }
    }

    // 4. Send the real minified error through the Sentry DSN bridge (`POST /api/{project}/envelope/`).
    const sentryTraceId = randomBytes(16).toString('hex');
    const sentryTail = new TailRecorder(base, 'service:e2e-vite-sentry');
    await sentryTail.ready;
    const eventId = randomBytes(16).toString('hex');
    const sentryEvent = JSON.stringify({
      event_id: eventId,
      timestamp: Date.now() / 1000,
      level: 'error',
      platform: 'javascript',
      release,
      contexts: { trace: { trace_id: sentryTraceId } },
      exception: {
        values: [
          {
            type: caught.name,
            value: caught.message,
            stacktrace: {
              frames: [
                {
                  filename: `https://shop.example.com/assets/${jsFile}`,
                  function: 'minifiedFn',
                  lineno: minifiedLoc?.lineno ?? 1,
                  colno: minifiedLoc?.colno ?? 1,
                  in_app: true,
                },
              ],
            },
          },
        ],
      },
    });
    const envelope =
      `${JSON.stringify({ event_id: eventId })}\n` +
      `${JSON.stringify({ type: 'event', length: Buffer.byteLength(sentryEvent) })}\n` +
      `${sentryEvent}\n`;
    const sentryRes = await fetch(`${base}/api/e2e-vite-sentry/envelope/`, {
      method: 'POST',
      headers: {
        'content-type': 'application/x-sentry-envelope',
        'content-encoding': 'gzip',
        'x-sentry-auth': 'Sentry sentry_version=7, sentry_key=local-e2e',
      },
      body: gzipSync(Buffer.from(envelope, 'utf8')),
    });
    if (!sentryRes.ok) {
      problems.push(`Sentry envelope returned ${sentryRes.status}: ${await sentryRes.text()}`);
    } else {
      const body = (await sentryRes.json()) as { id?: string };
      if (body.id !== eventId) {
        problems.push(`Sentry envelope returned id=${String(body.id)}, expected ${eventId}`);
      }
    }
    await sentryTail.close(() => sentryTail.logs.length >= 1, 5_000);
    if (sentryTail.logs.length < 1) {
      problems.push('Sentry exception was not streamed on /api/tail');
    }

    const traceRes = await fetch(`${base}/api/traces/${sentryTraceId}`);
    if (!traceRes.ok) {
      problems.push(`GET /api/traces/${sentryTraceId} returned ${traceRes.status}`);
    } else {
      const trace = (await traceRes.json()) as { logs: LogRowJson[] };
      if (trace.logs.length !== 1) {
        problems.push(`expected 1 Sentry correlated log on trace, got ${trace.logs.length}`);
      } else {
        const frames = trace.logs[0]?.attributes['exception.frames'] as SymbolicatedFrameJson[];
        assertSymbolicatedFrame('Sentry envelope', frames ?? [], problems);
      }
    }
  } finally {
    await rm(workDir, { recursive: true, force: true });
  }
  return problems;
}
