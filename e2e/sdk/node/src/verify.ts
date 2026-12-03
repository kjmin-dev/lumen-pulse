/** Span IDs an exporter program prints on stdout after flushing. */
export interface ExportedTrace {
  readonly service: string;
  readonly traceId: string;
  readonly root: string;
  readonly child: string;
  readonly grandchild: string;
  /** Logs the program emitted inside the `call payments` span. */
  readonly expectLogs: number;
}

type Json = null | boolean | number | string | readonly Json[] | { readonly [key: string]: Json };
type JsonObject = { readonly [key: string]: Json };

function isObject(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function objects(value: Json | undefined): readonly JsonObject[] {
  return Array.isArray(value) ? value.filter(isObject) : [];
}

function field(value: Json | undefined, key: string): Json | undefined {
  return isObject(value) ? value[key] : undefined;
}

export function parseExportedTrace(stdout: string): ExportedTrace {
  const line = stdout.trim().split('\n').at(-1) ?? '';
  const value: unknown = JSON.parse(line);
  if (
    !isObject(value) ||
    typeof value['service'] !== 'string' ||
    typeof value['traceId'] !== 'string' ||
    typeof value['root'] !== 'string' ||
    typeof value['child'] !== 'string' ||
    typeof value['grandchild'] !== 'string' ||
    typeof value['expectLogs'] !== 'number'
  ) {
    throw new Error(`exporter printed no span IDs: ${line}`);
  }
  return {
    service: value['service'],
    traceId: value['traceId'],
    root: value['root'],
    child: value['child'],
    grandchild: value['grandchild'],
    expectLogs: value['expectLogs'],
  };
}

function durationOf(span: JsonObject): number {
  return typeof span['durationMs'] === 'number' ? span['durationMs'] : 0;
}

async function getJson(url: string): Promise<{ status: number; body: Json }> {
  const response = await fetch(url);
  const body: unknown = await response.json();
  return { status: response.status, body: body as Json };
}

/**
 * Checks the stored trace tree (`GET /api/traces/{id}`), attribute value types, span-correlated
 * logs, and the DSL search endpoints. Returns a list of problems (empty when everything holds).
 */
export async function verifyStoredTrace(base: string, ids: ExportedTrace): Promise<string[]> {
  const problems: string[] = [];
  const ok = (condition: boolean, message: string) => {
    if (!condition) problems.push(message);
  };

  const { status, body } = await getJson(`${base}/api/traces/${ids.traceId}`);
  ok(status === 200, `GET /api/traces status ${status}`);
  const spans = objects(field(body, 'spans'));
  const logs = objects(field(body, 'logs'));
  ok(spans.length === 3, `expected 3 spans, got ${spans.length}`);
  const byId = new Map(spans.map((s) => [s['spanId'], s]));
  const root = byId.get(ids.root);
  const child = byId.get(ids.child);
  const grandchild = byId.get(ids.grandchild);
  if (!root || !child || !grandchild) {
    problems.push(`missing spans: root=${!!root} child=${!!child} grandchild=${!!grandchild}`);
    return problems;
  }

  const now = Date.now();
  const plausibleEpochMs = (ms: Json | undefined) =>
    typeof ms === 'number' && ms > now - 10 * 60_000 && ms <= now + 60_000;
  ok(root['parentSpanId'] === null, `root parentSpanId=${JSON.stringify(root['parentSpanId'])}`);
  ok(child['parentSpanId'] === ids.root, `child parentSpanId=${String(child['parentSpanId'])}`);
  ok(
    grandchild['parentSpanId'] === ids.child,
    `grandchild parent=${String(grandchild['parentSpanId'])}`,
  );
  for (const [name, span, kind] of [
    ['root', root, 'server'],
    ['child', child, 'client'],
    ['grandchild', grandchild, 'internal'],
  ] as const) {
    ok(span['traceId'] === ids.traceId, `${name} traceId=${String(span['traceId'])}`);
    ok(span['service'] === ids.service, `${name} service=${String(span['service'])}`);
    ok(plausibleEpochMs(span['startedAtMs']), `${name} startedAtMs=${String(span['startedAtMs'])}`);
    const duration = span['durationMs'];
    ok(
      typeof duration === 'number' && duration > 0 && duration < 60_000,
      `${name} durationMs=${String(duration)}`,
    );
    ok(
      field(span['attributes'], 'otel.span.kind') === kind,
      `${name} otel.span.kind=${JSON.stringify(field(span['attributes'], 'otel.span.kind'))}`,
    );
  }
  ok(root['status'] === 'ok' && child['status'] === 'ok', 'root/child status should be ok');
  ok(grandchild['status'] === 'error', `grandchild status=${String(grandchild['status'])}`);
  ok(
    root['name'] === 'GET /checkout' &&
      child['name'] === 'call payments' &&
      grandchild['name'] === 'validate card',
    `names: ${String(root['name'])} | ${String(child['name'])} | ${String(grandchild['name'])}`,
  );
  ok(
    durationOf(root) >= durationOf(child) && durationOf(child) >= durationOf(grandchild),
    'durations are not nested',
  );
  ok(
    field(grandchild['attributes'], 'otel.status_description') === 'card declined',
    'grandchild status description missing',
  );

  const rootAttrs = root['attributes'];
  ok(field(rootAttrs, 'http.request.method') === 'GET', 'root string attribute');
  ok(field(rootAttrs, 'http.response.status_code') === 200, 'root int attribute');
  ok(field(rootAttrs, 'e2e.flag') === true, 'root bool attribute');
  ok(field(rootAttrs, 'e2e.ratio') === 0.75, 'root double attribute');
  ok(
    JSON.stringify(field(rootAttrs, 'e2e.tags')) === '["alpha","beta","gamma"]',
    `root array attribute ${JSON.stringify(field(rootAttrs, 'e2e.tags'))}`,
  );
  const childAttrs = child['attributes'];
  ok(
    field(childAttrs, 'e2e.retries') === 3 &&
      field(childAttrs, 'e2e.cached') === false &&
      field(childAttrs, 'e2e.latency_budget') === 12.5 &&
      field(childAttrs, 'peer.service') === 'payments',
    `child attributes ${JSON.stringify(childAttrs)}`,
  );
  const events = JSON.stringify(field(childAttrs, 'otel.events') ?? null);
  ok(events.includes('retrying') && events.includes('timeout'), `child events ${events}`);

  ok(logs.length === ids.expectLogs, `expected ${ids.expectLogs} logs, got ${logs.length}`);
  const slow = logs.find((l) => l['body'] === `payment call slow (${ids.service})`);
  ok(
    slow !== undefined,
    `no "payment call slow" log; bodies=${JSON.stringify(logs.map((l) => l['body']))}`,
  );
  if (slow) {
    const attrs = slow['attributes'];
    ok(
      field(attrs, 'e2e.order_id') === 'ord-42' &&
        field(attrs, 'e2e.amount') === 19.99 &&
        field(attrs, 'e2e.items') === 3,
      `log attributes ${JSON.stringify(attrs)}`,
    );
  }
  for (const log of logs) {
    const tag = `log ${JSON.stringify(log['body'])}`;
    ok(log['traceId'] === ids.traceId, `${tag} traceId=${String(log['traceId'])}`);
    ok(log['service'] === ids.service, `${tag} service=${String(log['service'])}`);
    ok(log['severity'] === 'WARN', `${tag} severity=${String(log['severity'])}`);
    ok(
      field(log['attributes'], 'otel.span_id') === ids.child,
      `${tag} not correlated to child span`,
    );
    ok(plausibleEpochMs(log['timestampMs']), `${tag} timestampMs=${String(log['timestampMs'])}`);
  }

  const q = encodeURIComponent(`service:${ids.service}`);
  const spanSearch = objects(field((await getJson(`${base}/api/spans?q=${q}`)).body, 'spans'));
  ok(
    spanSearch.filter((s) => s['traceId'] === ids.traceId).length === 3,
    `/api/spans returned ${spanSearch.length} spans`,
  );
  const logSearch = objects(field((await getJson(`${base}/api/logs?q=${q}`)).body, 'logs'));
  ok(
    logSearch.some((l) => l['traceId'] === ids.traceId),
    `/api/logs returned ${logSearch.length} logs`,
  );
  return problems;
}

/** One `/api/tail` subscription that records every span and log frame it receives. */
export class TailRecorder {
  readonly spans: JsonObject[] = [];
  readonly logs: JsonObject[] = [];
  readonly #abort = new AbortController();
  readonly #done: Promise<void>;
  readonly ready: Promise<void>;

  constructor(base: string, query: string) {
    const ready = Promise.withResolvers<void>();
    this.ready = ready.promise;
    this.#done = this.#read(`${base}/api/tail?${new URLSearchParams({ q: query })}`, () =>
      ready.resolve(),
    ).catch((error: unknown) => {
      ready.reject(error);
    });
  }

  async #read(url: string, markReady: () => void): Promise<void> {
    const response = await fetch(url, { signal: this.#abort.signal });
    if (response.status !== 200 || !response.body) {
      throw new Error(`GET /api/tail status ${response.status}`);
    }
    const decoder = new TextDecoder();
    let buffer = '';
    for await (const chunk of response.body) {
      buffer += decoder.decode(chunk, { stream: true });
      let end = buffer.indexOf('\n\n');
      while (end !== -1) {
        const frame = buffer.slice(0, end);
        buffer = buffer.slice(end + 2);
        end = buffer.indexOf('\n\n');
        if (frame.includes(': lumen-pulse live tail')) markReady();
        const event = /^event: (\w+)$/m.exec(frame)?.[1];
        const data = /^data: (.*)$/m.exec(frame)?.[1];
        if (!event || data === undefined) continue;
        const value: unknown = JSON.parse(data);
        if (!isObject(value)) continue;
        if (event === 'span') this.spans.push(value);
        if (event === 'log') this.logs.push(value);
      }
    }
  }

  /** Waits until `predicate` holds (or `timeoutMs` passes), then closes the stream. */
  async close(predicate: () => boolean, timeoutMs: number): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    while (!predicate() && Date.now() < deadline) {
      // oxlint-disable-next-line no-await-in-loop -- polling: each wait depends on the last check
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
    this.#abort.abort();
    await this.#done;
  }
}

/** The live tail must have streamed the whole trace and its logs, and nothing else. */
export function verifyTail(tail: TailRecorder, ids: ExportedTrace): string[] {
  const problems: string[] = [];
  const spanIds = new Set(tail.spans.map((s) => s['spanId']));
  for (const id of [ids.root, ids.child, ids.grandchild]) {
    if (!spanIds.has(id)) problems.push(`live tail missed span ${id}`);
  }
  if (tail.spans.length !== 3) problems.push(`live tail streamed ${tail.spans.length} spans`);
  if (tail.logs.length !== ids.expectLogs) {
    problems.push(`live tail streamed ${tail.logs.length} logs, expected ${ids.expectLogs}`);
  }
  for (const record of [...tail.spans, ...tail.logs]) {
    if (record['service'] !== ids.service) {
      problems.push(`live tail leaked a record of service ${String(record['service'])}`);
    }
  }
  return problems;
}
