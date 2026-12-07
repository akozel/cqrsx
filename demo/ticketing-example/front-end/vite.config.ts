/// <reference types="vitest/config" />
import { fileURLToPath, URL } from 'node:url'
import { defineConfig } from 'vite'
import vue from '@vitejs/plugin-vue'
import tailwindcss from '@tailwindcss/vite'

// The back-end of the box office (`TICKETING_HTTP_ADDR`, by default 127.0.0.1:8081).
const boxOffice = process.env.BOX_OFFICE_URL ?? 'http://127.0.0.1:8081'

// One origin for the UI and the API: the dev server proxies `/api`, so the box office needs no CORS.
export default defineConfig({
  plugins: [vue(), tailwindcss()],
  resolve: { alias: { '@': fileURLToPath(new URL('./src', import.meta.url)) } },
  server: { port: 5174, strictPort: true, proxy: { '/api': boxOffice } },
  preview: { port: 5174, strictPort: true, proxy: { '/api': boxOffice } },
  test: { environment: 'node', include: ['src/**/*.spec.ts'] },
})
