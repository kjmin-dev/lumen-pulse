import tailwindcss from '@tailwindcss/vite';
import react from '@vitejs/plugin-react';
import { defineConfig, loadEnv, type ProxyOptions } from 'vite';

export default defineConfig(({ mode }) => {
  // `lumen-pulse serve` address; override with LUMEN_PULSE_URL=http://host:port pnpm dev:console.
  const target = loadEnv(mode, '.', 'LUMEN_PULSE_')['LUMEN_PULSE_URL'] ?? 'http://127.0.0.1:4318';
  const proxy: Record<string, ProxyOptions> = {
    '/api': {
      target,
      configure: (server) => {
        // When the server goes away mid-stream, end the browser's side too: otherwise the live
        // tail's `EventSource` keeps a dead stream open and never reconnects (and resumes).
        server.on('proxyRes', (upstream, _req, res) => {
          upstream.on('close', () => {
            if (!upstream.complete) res.destroy();
          });
        });
      },
    },
    '/healthz': { target },
  };
  return {
    plugins: [react(), tailwindcss()],
    server: { proxy },
    preview: { proxy },
  };
});
