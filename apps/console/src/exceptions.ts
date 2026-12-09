import type { Attributes, JsonValue } from './api.js';

export interface SymbolicatedFrame {
  readonly function: string | null;
  readonly filename: string;
  readonly lineno: number | null;
  readonly colno: number | null;
  readonly symbolicated: boolean;
  readonly rawFilename: string | null;
  readonly rawLineno: number | null;
  readonly rawColno: number | null;
  readonly contextLine: string | null;
  readonly preContext: readonly string[];
  readonly postContext: readonly string[];
}

export interface ExceptionDetails {
  readonly source: 'rum' | 'sentry';
  readonly type: string | null;
  readonly value: string;
  readonly release: string | null;
  readonly route: string | null;
  readonly symbolicated: boolean;
  readonly frames: readonly SymbolicatedFrame[];
}

function asString(value: JsonValue | undefined): string | null {
  return typeof value === 'string' && value.length > 0 ? value : null;
}

function asNumber(value: JsonValue | undefined): number | null {
  return typeof value === 'number' && Number.isFinite(value) ? value : null;
}

function asStringList(value: JsonValue | undefined): readonly string[] {
  if (!Array.isArray(value)) return [];
  const out: string[] = [];
  for (const item of value) {
    if (typeof item === 'string') out.push(item);
  }
  return out;
}

function isObject(value: JsonValue | undefined): value is { readonly [key: string]: JsonValue } {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function parseFrame(raw: JsonValue): SymbolicatedFrame | null {
  if (!isObject(raw)) return null;
  const filename = asString(raw['filename']);
  if (!filename) return null;
  return {
    function: asString(raw['function']),
    filename,
    lineno: asNumber(raw['lineno']),
    colno: asNumber(raw['colno']),
    symbolicated: raw['symbolicated'] === true,
    rawFilename: asString(raw['rawFilename']),
    rawLineno: asNumber(raw['rawLineno']),
    rawColno: asNumber(raw['rawColno']),
    contextLine: typeof raw['contextLine'] === 'string' ? raw['contextLine'] : null,
    preContext: asStringList(raw['preContext']),
    postContext: asStringList(raw['postContext']),
  };
}

/**
 * Extracts structured exception frames from a `LogRecord`'s `attributes` when the log was
 * produced by `@lumen-pulse/web` (`JS_ERROR`) or the Sentry DSN bridge.
 */
export function extractException(attributes: Attributes): ExceptionDetails | null {
  if (attributes['lumen.kind'] !== 'exception') return null;
  const rawFrames = attributes['exception.frames'];
  const frames: SymbolicatedFrame[] = [];
  if (Array.isArray(rawFrames)) {
    for (const item of rawFrames) {
      const parsed = parseFrame(item);
      if (parsed) frames.push(parsed);
    }
  }
  const source = attributes['exception.source'] === 'sentry' ? 'sentry' : 'rum';
  return {
    source,
    type: asString(attributes['exception.type']),
    value: asString(attributes['exception.value']) ?? '',
    release: asString(attributes['exception.release']),
    route: asString(attributes['exception.route']),
    symbolicated: attributes['exception.symbolicated'] === true,
    frames,
  };
}

export function formatFrameLocation(
  filename: string,
  lineno: number | null,
  colno: number | null,
): string {
  if (lineno === null) return filename;
  return colno === null ? `${filename}:${lineno}` : `${filename}:${lineno}:${colno}`;
}

export function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / (1024 * 1024)).toFixed(2)} MB`;
}

/**
 * Infers a Vite asset `urlPath` from a chosen `.map` filename:
 * `index-Abc123.js.map` -> `/assets/index-Abc123.js`.
 */
export function inferUrlPathFromMapFile(filename: string): string {
  const clean = filename.replace(/\\/g, '/').replace(/^\/+/, '');
  const withoutMap = clean.endsWith('.map') ? clean.slice(0, -4) : clean;
  if (!withoutMap) return '';
  return withoutMap.includes('/') ? `/${withoutMap}` : `/assets/${withoutMap}`;
}
