import { defineConfig } from 'vitest/config';
import react from '@vitejs/plugin-react';

// base './' + a hash router: the built site works from any sub-path (GitHub Pages project sites).
export default defineConfig({
  base: './',
  plugins: [react()],
  server: {
    port: 5173,
    // docs/ lives one directory up; the Decisions and Benchmarks pages import it at build time.
    fs: { allow: ['..'] },
    // Same routing as nginx.conf. The first matching key wins, so the specific ones come first.
    proxy: {
      '/api/v1/orderbook': { target: 'http://localhost:8081', changeOrigin: true, rewrite: (p) => p.replace(/^\/api/, '') },
      '/ws/market-data': { target: 'ws://localhost:8081', ws: true, rewrite: () => '/ws/v1/orderbook' },
      '/api': { target: 'http://localhost:8080', changeOrigin: true, rewrite: (p) => p.replace(/^\/api/, '') },
    },
  },
  test: { environment: 'node', include: ['src/**/*.test.ts'] },
});
