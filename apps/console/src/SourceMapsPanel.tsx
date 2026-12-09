import { useState, type ChangeEvent, type FormEvent } from 'react';
import { deleteSourceMap, fetchSourceMaps, uploadSourceMap } from './api.js';
import { formatBytes, inferUrlPathFromMapFile } from './exceptions.js';
import { useResource } from './useResource.js';

const timeFormat = new Intl.DateTimeFormat(undefined, {
  month: 'short',
  day: '2-digit',
  hour: '2-digit',
  minute: '2-digit',
  hour12: false,
});

export function SourceMapsPanel({ tick }: { readonly tick: number }) {
  const [open, setOpen] = useState(false);
  const [reload, setReload] = useState(0);
  const [release, setRelease] = useState('');
  const [urlPath, setUrlPath] = useState('');
  const [mapText, setMapText] = useState('');
  const [fileName, setFileName] = useState('');
  const [status, setStatus] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  const maps = useResource(open ? `sourcemaps|${tick}|${reload}` : null, fetchSourceMaps);

  const onFileChange = (event: ChangeEvent<HTMLInputElement>) => {
    const file = event.target.files?.[0];
    if (!file) return;
    setFileName(file.name);
    if (!urlPath) {
      setUrlPath(inferUrlPathFromMapFile(file.name));
    }
    void file.text().then((text) => setMapText(text));
  };

  const onUpload = (event: FormEvent) => {
    event.preventDefault();
    if (!urlPath.trim() || !mapText.trim()) {
      setStatus('Select a .map file and provide the asset URL path.');
      return;
    }
    setBusy(true);
    setStatus(null);
    const controller = new AbortController();
    uploadSourceMap(release, urlPath.trim(), mapText, controller.signal)
      .then((meta) => {
        setStatus(`Uploaded ${meta.urlPath} (${formatBytes(meta.rawBytes)})`);
        setMapText('');
        setFileName('');
        setUrlPath('');
        setReload((n) => n + 1);
      })
      .catch((error: unknown) => {
        setStatus(error instanceof Error ? error.message : String(error));
      })
      .finally(() => setBusy(false));
  };

  const onDelete = (id: number) => {
    const controller = new AbortController();
    deleteSourceMap(id, controller.signal)
      .then(() => setReload((n) => n + 1))
      .catch((error: unknown) => {
        setStatus(error instanceof Error ? error.message : String(error));
      });
  };

  return (
    <section className="rounded-xl border border-zinc-800 bg-zinc-900/60 p-4">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <button
          type="button"
          onClick={() => setOpen((v) => !v)}
          className="flex items-center gap-2 text-sm font-medium text-zinc-300 hover:text-zinc-100"
        >
          <span>{open ? '▾' : '▸'} Source maps &amp; Sentry DSN bridge</span>
          {maps.data && (
            <span className="font-mono text-xs text-zinc-500">{maps.data.length} stored</span>
          )}
        </button>
        <span className="font-mono text-[11px] text-zinc-500">
          DSN: <code>http://&lt;sentry-key&gt;@127.0.0.1:4318/&lt;project&gt;</code>
        </span>
      </div>

      {open && (
        <div className="mt-4 space-y-4">
          <form onSubmit={onUpload} className="grid gap-2 md:grid-cols-[1fr_1fr_auto_auto]">
            <input
              type="text"
              value={release}
              onChange={(e) => setRelease(e.target.value)}
              placeholder="release (optional, e.g. web@1.0.0)"
              className="rounded-lg border border-zinc-700 bg-zinc-950 px-3 py-1.5 font-mono text-xs text-zinc-100 focus:border-violet-500 focus:outline-none"
            />
            <input
              type="text"
              value={urlPath}
              onChange={(e) => setUrlPath(e.target.value)}
              placeholder="asset urlPath (e.g. /assets/index-abc.js)"
              className="rounded-lg border border-zinc-700 bg-zinc-950 px-3 py-1.5 font-mono text-xs text-zinc-100 focus:border-violet-500 focus:outline-none"
            />
            <label className="cursor-pointer rounded-lg border border-zinc-700 bg-zinc-950 px-3 py-1.5 text-center font-mono text-xs text-zinc-300 hover:border-violet-500">
              {fileName || 'choose .map'}
              <input type="file" accept=".map,.json" onChange={onFileChange} className="hidden" />
            </label>
            <button
              type="submit"
              disabled={busy}
              className="rounded-lg bg-violet-600 px-3 py-1.5 font-mono text-xs font-medium text-white hover:bg-violet-500 disabled:opacity-50"
            >
              {busy ? 'uploading…' : 'Upload map'}
            </button>
          </form>

          {status && <p className="font-mono text-xs text-zinc-300">{status}</p>}
          {maps.error && <p className="font-mono text-xs text-rose-400">{maps.error}</p>}

          {maps.data && maps.data.length === 0 && (
            <p className="font-mono text-xs text-zinc-500">
              No source maps uploaded yet. Upload a Vite <code>dist/assets/*.js.map</code> above or
              run <code>lumen-pulse sourcemaps upload &lt;db&gt; --release &lt;rel&gt; dist/</code>.
            </p>
          )}

          {maps.data && maps.data.length > 0 && (
            <div className="space-y-1.5">
              {maps.data.map((m) => (
                <div
                  key={m.id}
                  className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-zinc-800 bg-zinc-950/70 px-3 py-1.5 font-mono text-xs"
                >
                  <div className="min-w-0 truncate">
                    <span className="text-zinc-100">{m.urlPath}</span>
                    {m.release && (
                      <span className="ml-2 rounded bg-zinc-800 px-1.5 py-0.5 text-[11px] text-violet-300">
                        {m.release}
                      </span>
                    )}
                    {m.debugId && (
                      <span className="ml-2 text-[11px] text-zinc-500">
                        debugId={m.debugId.slice(0, 8)}…
                      </span>
                    )}
                  </div>
                  <div className="flex shrink-0 items-center gap-3 text-zinc-400">
                    <span>{formatBytes(m.rawBytes)}</span>
                    <span>{timeFormat.format(new Date(m.uploadedAtMs))}</span>
                    <button
                      type="button"
                      onClick={() => onDelete(m.id)}
                      className="text-rose-400 hover:text-rose-300"
                    >
                      delete
                    </button>
                  </div>
                </div>
              ))}
            </div>
          )}
        </div>
      )}
    </section>
  );
}
