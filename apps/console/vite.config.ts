import tailwindcss from '@tailwindcss/vite';
import react from '@vitejs/plugin-react';
import { defineConfig, loadEnv } from 'vite';

export default defineConfig(({ mode }) => {
  // `lumen-pulse serve` address; override with LUMEN_PULSE_URL=http://host:port pnpm dev:console.
  const target = loadEnv(mode, '.', 'LUMEN_PULSE_')['LUMEN_PULSE_URL'] ?? 'http://127.0.0.1:4318';
  const proxy = { '/api': { target }, '/healthz': { target } };
  return {
    plugins: [react(), tailwindcss()],
    server: { proxy },
    preview: { proxy },
  };
});
