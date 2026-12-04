import { type FormEvent, type ReactNode, useEffect, useState } from 'react';
import { fetchSession, onUnauthorized, signIn } from './api.js';

type Gate =
  | { readonly kind: 'checking' }
  | { readonly kind: 'open' }
  | { readonly kind: 'signed-out'; readonly error: string | null };

/**
 * Renders `children` once the server lets this browser read: immediately when it runs without
 * `--read-token`, otherwise after the read token is exchanged for a session cookie. Any later
 * `401` (a restarted server forgets sessions) returns to the sign-in form.
 */
export function SessionGate({ children }: { readonly children: ReactNode }) {
  const [gate, setGate] = useState<Gate>({ kind: 'checking' });
  const [token, setToken] = useState('');
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    const controller = new AbortController();
    fetchSession(controller.signal).then(
      (status) => {
        setGate(
          status.required && !status.authenticated
            ? { kind: 'signed-out', error: null }
            : { kind: 'open' },
        );
      },
      // An unreachable server is reported by the console itself.
      () => {
        if (!controller.signal.aborted) setGate({ kind: 'open' });
      },
    );
    const stop = onUnauthorized(() => setGate({ kind: 'signed-out', error: null }));
    return () => {
      controller.abort();
      stop();
    };
  }, []);

  const submit = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    setBusy(true);
    signIn(token, new AbortController().signal).then(
      () => {
        setBusy(false);
        setToken('');
        setGate({ kind: 'open' });
      },
      (error: unknown) => {
        setBusy(false);
        setGate({
          kind: 'signed-out',
          error: error instanceof Error ? error.message : String(error),
        });
      },
    );
  };

  if (gate.kind === 'open') return children;
  if (gate.kind === 'checking') return null;
  return (
    <main className="mx-auto flex min-h-screen max-w-sm flex-col justify-center gap-4 p-6">
      <p className="font-mono text-xs tracking-widest text-violet-400 uppercase">lumen-pulse</p>
      <h1 className="text-xl font-semibold text-zinc-100">Sign in</h1>
      <p className="text-sm text-zinc-400">
        This server runs with <code className="text-zinc-300">--read-token</code>. Enter that token
        to open the console; it is exchanged for an HttpOnly session cookie.
      </p>
      <form onSubmit={submit} className="space-y-3">
        <input
          type="password"
          autoComplete="current-password"
          aria-label="Read token"
          value={token}
          onChange={(event) => setToken(event.target.value)}
          className="w-full rounded-lg border border-zinc-700 bg-zinc-900 px-3 py-2 font-mono text-sm text-zinc-100 outline-none focus:border-violet-500"
        />
        {gate.error && <p className="text-sm text-rose-400">{gate.error}</p>}
        <button
          type="submit"
          disabled={busy || token === ''}
          className="w-full rounded-lg bg-violet-600 px-3 py-2 text-sm font-medium text-white hover:bg-violet-500 disabled:opacity-50"
        >
          {busy ? 'Signing in…' : 'Sign in'}
        </button>
      </form>
    </main>
  );
}
