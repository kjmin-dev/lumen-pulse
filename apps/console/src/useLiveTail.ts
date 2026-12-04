import { useEffect, useState } from 'react';
import {
  parseLagged,
  parseTailEvent,
  prependCapped,
  TAIL_CAPACITY,
  type TailEntry,
  tailUrl,
} from './tailEvents.js';

export type TailStatus = 'off' | 'connecting' | 'live' | 'reconnecting' | 'closed';

export interface LiveTail {
  /** Newest first, at most `TAIL_CAPACITY`. */
  readonly entries: readonly TailEntry[];
  readonly status: TailStatus;
  /** Records received since this stream started. */
  readonly received: number;
  /** Records the server skipped because this client fell behind (`event: lagged`). */
  readonly dropped: number;
}

const OFF: LiveTail = { entries: [], status: 'off', received: 0, dropped: 0 };
const CONNECTING: LiveTail = { ...OFF, status: 'connecting' };

function textOf(event: Event): string {
  return event instanceof MessageEvent && typeof event.data === 'string' ? event.data : '';
}

/**
 * Streams `GET /api/tail?q=<query>` through `EventSource`; `null` streams nothing. After a
 * network error or server restart `EventSource` reconnects on its own and sends the last frame
 * id as `Last-Event-ID`, and the server first replays the matching records committed in between
 * (anything beyond its replay limit arrives as `lagged`), so a reconnect leaves no silent gap.
 * Records are batched into one state update per animation frame, so a 2,000 events/sec stream
 * renders at display rate and each record appears within one frame.
 *
 * One hook instance serves one stream: mount it in a component keyed by the query (as
 * `LiveTail` does) so a new query or a restarted stream starts from empty state and fresh keys.
 */
export function useLiveTail(query: string | null): LiveTail {
  const [state, setState] = useState<LiveTail>(query === null ? OFF : CONNECTING);

  useEffect(() => {
    if (query === null) return undefined;
    const source = new EventSource(tailUrl(query));
    let pending: TailEntry[] = [];
    let pendingReceived = 0;
    let pendingDropped = 0;
    let frame = 0;
    let seq = 0;

    const flush = () => {
      frame = 0;
      const batch = pending;
      const received = pendingReceived;
      const dropped = pendingDropped;
      pending = [];
      pendingReceived = 0;
      pendingDropped = 0;
      setState((prev) => ({
        ...prev,
        entries: prependCapped(prev.entries, batch),
        received: prev.received + received,
        dropped: prev.dropped + dropped,
      }));
    };
    const schedule = () => {
      if (frame === 0) frame = requestAnimationFrame(flush);
    };
    const onRecord = (event: Event) => {
      const entry = parseTailEvent(event.type, textOf(event), String(seq));
      seq += 1;
      if (!entry) return;
      pending.push(entry);
      pendingReceived += 1;
      // Animation frames pause in background tabs: keep only what the panel can show.
      if (pending.length > TAIL_CAPACITY) pending = pending.slice(-TAIL_CAPACITY);
      schedule();
    };
    const onLagged = (event: Event) => {
      pendingDropped += parseLagged(textOf(event));
      schedule();
    };
    const setStatus = (status: TailStatus) => {
      setState((prev) => ({ ...prev, status }));
    };

    source.addEventListener('span', onRecord);
    source.addEventListener('log', onRecord);
    source.addEventListener('lagged', onLagged);
    source.addEventListener('open', () => setStatus('live'));
    // A non-200 reply (`400` for an invalid query, `503` when the server is busy) closes the
    // source for good; network errors leave it reconnecting.
    source.addEventListener('error', () =>
      setStatus(source.readyState === EventSource.CLOSED ? 'closed' : 'reconnecting'),
    );
    return () => {
      source.close();
      if (frame !== 0) cancelAnimationFrame(frame);
    };
  }, [query]);

  return query === null ? OFF : state;
}
