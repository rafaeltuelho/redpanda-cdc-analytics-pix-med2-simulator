import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

// `make ui-dev`: Vite on :5173, with /api proxied to the engine's API (`make api`, :8000).
export default defineConfig({
  plugins: [react()],
  server: {
    proxy: { '/api': { target: process.env.MED2_API ?? 'http://127.0.0.1:8000', changeOrigin: true } },
  },
})
