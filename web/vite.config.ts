import { fileURLToPath, URL } from 'node:url';
import tailwindcss from '@tailwindcss/vite';
import react from '@vitejs/plugin-react';
import { defineConfig } from 'vite';

// SSE 票据 cookie 是 SameSite=Strict，必须同源，因此开发时经由代理访问 y-point。
const apiTarget = process.env.API_PROXY_TARGET ?? 'http://127.0.0.1:18080';
// S3 预签名直传在未配置公共对象存储域名时会按当前请求同源签发 /<bucket>/<key>，保持 changeOrigin: false 与原始路径以维持 SigV4 签名一致。
const s3Target = process.env.S3_PROXY_TARGET ?? 'http://127.0.0.1:19000';

export default defineConfig({
  plugins: [react(), tailwindcss()],
  resolve: {
    alias: [
      {
        find: '@file-viewer/renderer-iwork',
        replacement: fileURLToPath(
          new URL('./src/features/agent-runtime/emptyIworkRenderer.ts', import.meta.url),
        ),
      },
      { find: '@', replacement: fileURLToPath(new URL('./src', import.meta.url)) },
    ],
  },
  server: {
    host: '0.0.0.0',
    port: 5180,
    // WSL 访问 Windows 盘（/mnt/*）时收不到文件变更事件，需轮询。
    // 轮询会逐个 stat 文件并占用事件循环，排除构建产物与预览运行时资源，否则静态资源传输被拖慢数倍。
    watch: {
      usePolling: process.cwd().startsWith('/mnt/'),
      ignored: ['**/dist/**', '**/public/file-viewer/**', '**/public/office-fonts/**'],
    },
    proxy: {
      '/api': { target: apiTarget, changeOrigin: false },
      '/y-point': { target: s3Target, changeOrigin: false },
    },
  },
});
