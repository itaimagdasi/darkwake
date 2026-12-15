import react from "@vitejs/plugin-react";
import { defineConfig } from "vitest/config";

// In dev the UI talks to the API through the same /api prefix nginx serves in the container,
// so no CORS and no environment-specific URLs in the code.
export default defineConfig({
  plugins: [react()],
  // maplibre-gl alone is ~1 MB minified; one screen, one chunk, so the warning is noise.
  build: { chunkSizeWarningLimit: 1500 },
  server: {
    proxy: {
      "/api": {
        target: process.env.API_URL ?? "http://127.0.0.1:8000",
        ws: true,
        rewrite: (path) => path.replace(/^\/api/, ""),
      },
    },
  },
  test: { include: ["src/**/*.test.ts"] },
});
