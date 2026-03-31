import { defineConfig } from "vite";

export default defineConfig({
  build: {
    outDir: "../app/static",
    emptyOutDir: true,
    modulePreload: { polyfill: false },
  },
  html: {
    cspNonce: undefined,
  },
  server: {
    proxy: {
      "/api": {
        target: "http://localhost:8000",
        changeOrigin: true,
      },
    },
  },
});
