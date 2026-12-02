import { useEffect, useRef, useState } from 'react';

export interface Resource<T> {
  /** Last successful result; kept while a refresh is in flight or after a refresh of the same key fails. */
  readonly data: T | null;
  readonly error: string | null;
  readonly loading: boolean;
}

const IDLE: Resource<never> = { data: null, error: null, loading: false };

interface Settled<T> {
  /** The key whose request produced this state. */
  readonly key: string | null;
  readonly data: T | null;
  readonly error: string | null;
}

/**
 * Loads `load` whenever `key` changes (a `null` key clears the resource). In-flight requests
 * are aborted when the key changes or the component unmounts, so stale responses never land.
 * `loading` is derived (the latest settled key differs from `key`), so the effect only sets
 * state from async callbacks.
 */
export function useResource<T>(
  key: string | null,
  load: (signal: AbortSignal) => Promise<T>,
): Resource<T> {
  const loadRef = useRef(load);
  const [settled, setSettled] = useState<Settled<T>>({ key: null, data: null, error: null });

  // Declared first so the loader is current before the fetch effect below runs.
  useEffect(() => {
    loadRef.current = load;
  });

  useEffect(() => {
    if (key === null) return undefined;
    const controller = new AbortController();
    loadRef.current(controller.signal).then(
      (data) => {
        if (!controller.signal.aborted) setSettled({ key, data, error: null });
      },
      (error: unknown) => {
        if (controller.signal.aborted) return;
        const message = error instanceof Error ? error.message : String(error);
        // Keep the last data only when a refresh of the same key failed; data for an older key
        // (e.g. a previous query) would no longer match what the user asked for.
        setSettled((prev) => ({ key, data: prev.key === key ? prev.data : null, error: message }));
      },
    );
    return () => {
      controller.abort();
    };
  }, [key]);

  if (key === null) return IDLE;
  return { data: settled.data, error: settled.error, loading: settled.key !== key };
}

/** Returns `value` once it has stopped changing for `delayMs`. */
export function useDebounced<T>(value: T, delayMs: number): T {
  const [debounced, setDebounced] = useState(value);
  useEffect(() => {
    const timer = setTimeout(() => setDebounced(value), delayMs);
    return () => clearTimeout(timer);
  }, [value, delayMs]);
  return debounced;
}

/** A counter that increments every `intervalMs` while the page is visible and `enabled`. */
export function useTicker(intervalMs: number, enabled: boolean): number {
  const [tick, setTick] = useState(0);
  useEffect(() => {
    if (!enabled) return undefined;
    const timer = setInterval(() => {
      if (document.visibilityState === 'visible') setTick((t) => t + 1);
    }, intervalMs);
    return () => clearInterval(timer);
  }, [intervalMs, enabled]);
  return tick;
}
