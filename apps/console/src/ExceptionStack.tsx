import { extractException, formatFrameLocation, type SymbolicatedFrame } from './exceptions.js';
import type { Attributes } from './api.js';
import { keyed } from './waterfall.js';

function FrameSnippet({ frame }: { readonly frame: SymbolicatedFrame }) {
  if (frame.contextLine === null) return null;
  const targetLine = frame.lineno ?? 1;
  const startLine = Math.max(1, targetLine - frame.preContext.length);
  const preLines = frame.preContext.map((text, offset) => ({ lineNo: startLine + offset, text }));
  const postLines = frame.postContext.map((text, offset) => ({
    lineNo: targetLine + 1 + offset,
    text,
  }));
  return (
    <div className="mt-1 overflow-x-auto rounded border border-zinc-800 bg-zinc-950/90 py-1 font-mono text-[11px] leading-relaxed">
      {preLines.map((row) => (
        <div key={`pre-${row.lineNo}`} className="flex gap-2 px-2 text-zinc-500">
          <span className="w-8 shrink-0 select-none text-right">{row.lineNo}</span>
          <span className="whitespace-pre">{row.text}</span>
        </div>
      ))}
      <div className="flex gap-2 bg-rose-950/50 px-2 text-rose-200">
        <span className="w-8 shrink-0 select-none text-right text-rose-400">{targetLine}</span>
        <span className="whitespace-pre">{frame.contextLine}</span>
      </div>
      {postLines.map((row) => (
        <div key={`post-${row.lineNo}`} className="flex gap-2 px-2 text-zinc-500">
          <span className="w-8 shrink-0 select-none text-right">{row.lineNo}</span>
          <span className="whitespace-pre">{row.text}</span>
        </div>
      ))}
    </div>
  );
}

/**
 * Renders structured, locally-symbolicated stack frames for logs produced by `@lumen-pulse/web`
 * unhandled exceptions or the Sentry DSN bridge.
 */
export function ExceptionStack({ attributes }: { readonly attributes: Attributes }) {
  const details = extractException(attributes);
  if (!details || details.frames.length === 0) return null;

  return (
    <details className="mt-2 rounded border border-zinc-800/80 bg-zinc-900/60 px-2.5 py-1.5">
      <summary className="flex cursor-pointer flex-wrap items-center gap-1.5 text-[11px] text-zinc-300">
        <span className="rounded bg-zinc-800 px-1.5 py-0.5 uppercase text-zinc-300">
          {details.source}
        </span>
        <span
          className={`rounded px-1.5 py-0.5 ${
            details.symbolicated ? 'bg-emerald-950 text-emerald-300' : 'bg-amber-950 text-amber-300'
          }`}
        >
          {details.symbolicated ? 'symbolicated' : 'minified'}
        </span>
        {details.release && <span className="text-zinc-400">{details.release}</span>}
        <span className="text-zinc-500">
          {details.frames.length} frame{details.frames.length === 1 ? '' : 's'}
        </span>
      </summary>
      <ol className="mt-2 space-y-2">
        {keyed(
          details.frames,
          (f) => `${f.filename}:${f.lineno ?? 0}:${f.colno ?? 0}:${f.function ?? ''}`,
        ).map(([frameKey, frame]) => (
          <li key={frameKey} className="text-[11px]">
            <div className="flex flex-wrap items-baseline justify-between gap-2">
              <span className="text-zinc-200">
                <span className="text-violet-300">{frame.function ?? '<anonymous>'}</span>{' '}
                <span className="text-zinc-400">
                  ({formatFrameLocation(frame.filename, frame.lineno, frame.colno)})
                </span>
              </span>
              {frame.symbolicated && frame.rawFilename && (
                <span className="truncate text-[10px] text-zinc-500">
                  raw: {formatFrameLocation(frame.rawFilename, frame.rawLineno, frame.rawColno)}
                </span>
              )}
            </div>
            <FrameSnippet frame={frame} />
          </li>
        ))}
      </ol>
    </details>
  );
}
