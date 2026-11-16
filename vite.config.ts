import { fileURLToPath, URL } from 'node:url';
import react from '@vitejs/plugin-react';
import { defineConfig } from 'vite';

// SSE 票据 cookie 是 SameSite=Strict，必须同源，因此开发时经由代理访问 y-point。
const apiTarget = process.env.API_PROXY_TARGET ?? 'http://127.0.0.1:7769';

export default defineConfig({
  plugins: [react()],
  resolve: {
    alias: { '@': fileURLToPath(new URL('./src', import.meta.url)) },
  },
  server: {
    host: '127.0.0.1',
    port: 5180,
    // WSL 访问 Windows 盘（/mnt/*）时收不到文件变更事件，需轮询。
    watch: { usePolling: process.cwd().startsWith('/mnt/') },
    proxy: { '/api': { target: apiTarget, changeOrigin: true } },
  },
});
