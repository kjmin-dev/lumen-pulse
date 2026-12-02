import { useState } from 'react';
import { TAIL_CAPACITY } from './tailEvents.js';
import { type TailStatus, useLiveTail } from './useLiveTail.js';
import { formatDuration, severityClass } from './waterfall.js';

const STATUS_LABELS: Readonly<Record<TailStatus, { label: string; dot: string }>> = {
  off: { label: 'paused', dot: 'bg-zinc-600' },
  connecting: { label: 'connecting…', dot: 'bg-amber-400' },
  live: { label: 'live', dot: 'bg-emerald-400 animate-pulse' },
  reconnecting: { label: 'reconnecting…', dot: 'bg-amber-400' },
  closed: { label: 'stream closed (invalid query or server busy)', dot: 'bg-rose-500' },
};

const clock = new Intl.DateTimeFormat(undefined, {
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
  fractionalSecondDigits: 3,
  hour12: false,
});

interface LiveTailProps {
  readonly query: string;
  readonly enabled: boolean;
  readonly onToggle: (enabled: boolean) => void;
  readonly onSelectTrace: (traceId: string) => void;
}

/**
 * Server-Sent Events live tail (`GET /api/tail`) of spans and logs matching the DSL query, as
 * their batches commit. Every stream (new query, re-enabled, or retried) mounts a fresh panel,
 * so entries, counters, and status never carry over from an earlier stream.
 */
export function LiveTail(props: LiveTailProps) {
  const [attempt, setAttempt] = useState(0);
  return (
    <TailPanel
      key={props.enabled ? `${attempt}:${props.query}` : 'off'}
      {...props}
      onRetry={() => setAttempt((n) => n + 1)}
    />
  );
}

function TailPanel({
  query,
  enabled,
  onToggle,
  onSelectTrace,
  onRetry,
}: LiveTailProps & { readonly onRetry: () => void }) {
  const tail = useLiveTail(enabled ? query : null);
  const status = STATUS_LABELS[tail.status];

  return (
    <section
      aria-label="Live tail"
      className="space-y-2 rounded-xl border border-zinc-800 bg-zinc-900/60 p-4"
    >
      <div className="flex flex-wrap items-center justify-between gap-3">
        <h2 className="flex items-center gap-2 text-sm font-medium text-zinc-300">
          <span className={`inline-block h-2 w-2 rounded-full ${status.dot}`} />
          Live tail
          <span className="font-mono text-xs text-zinc-500">
            {status.label} · {tail.received.toLocaleString()} received
            {tail.dropped > 0 && (
              <span className="text-amber-300"> · {tail.dropped.toLocaleString()} skipped</span>
            )}
          </span>
          {tail.status === 'closed' && (
            <button
              type="button"
              onClick={onRetry}
              className="font-mono text-xs text-violet-400 hover:text-violet-300"
            >
              retry
            </button>
          )}
        </h2>
        <label className="flex items-center gap-1.5 font-mono text-xs text-zinc-400">
          <input type="checkbox" checked={enabled} onChange={(e) => onToggle(e.target.checked)} />
          stream
        </label>
      </div>
      <ol className="max-h-72 space-y-1 overflow-y-auto font-mono text-xs" aria-live="off">
        {tail.entries.map((entry) =>
          entry.kind === 'span' ? (
            <li key={entry.key}>
              <button
                type="button"
                onClick={() => onSelectTrace(entry.span.traceId)}
                className="flex w-full items-center gap-2 rounded px-2 py-1 text-left hover:bg-zinc-800/70"
              >
                <span className="shrink-0 text-zinc-500">
                  {clock.format(entry.span.startedAtMs)}
                </span>
                <span className="shrink-0 rounded bg-violet-950 px-1.5 text-violet-300">span</span>
                <span className="shrink-0 text-zinc-400">{entry.span.service}</span>
                <span className="min-w-0 flex-1 truncate text-zinc-100">{entry.span.name}</span>
                <span
                  className={`shrink-0 ${entry.span.status === 'error' ? 'text-rose-400' : 'text-emerald-400'}`}
                >
                  {formatDuration(entry.span.durationMs)}
                </span>
              </button>
            </li>
          ) : (
            <li key={entry.key} className="flex items-center gap-2 px-2 py-1">
              <span className="shrink-0 text-zinc-500">{clock.format(entry.log.timestampMs)}</span>
              <span className="shrink-0 rounded bg-sky-950 px-1.5 text-sky-300">log</span>
              <span className={`shrink-0 ${severityClass(entry.log.severity)}`}>
                {entry.log.severity}
              </span>
              <span className="shrink-0 text-zinc-400">{entry.log.service}</span>
              <span className="min-w-0 flex-1 truncate text-zinc-200">{entry.log.body}</span>
              {entry.log.traceId && (
                <button
                  type="button"
                  onClick={() => entry.log.traceId && onSelectTrace(entry.log.traceId)}
                  className="shrink-0 text-violet-400 hover:text-violet-300"
                >
                  trace →
                </button>
              )}
            </li>
          ),
        )}
      </ol>
      {(tail.status === 'live' || tail.status === 'connecting') && tail.entries.length === 0 && (
        <p className="text-xs text-zinc-500">
          Waiting for matching spans and logs. The newest {TAIL_CAPACITY} are kept here.
        </p>
      )}
    </section>
  );
}
