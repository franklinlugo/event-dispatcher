import tailwindcss from "@tailwindcss/vite";
import react from "@vitejs/plugin-react";
import { defineConfig } from "vitest/config";

// The browser calls /api on the dashboard's own origin and Vite forwards it to the API, so the API
// needs no CORS. In production the reverse proxy that serves the dashboard does the same.
const apiUrl = `http://localhost:${process.env.API_PORT ?? "3000"}`;

export default defineConfig({
  plugins: [react(), tailwindcss()],
  server: {
    proxy: {
      "/api": { target: apiUrl, rewrite: (path) => path.replace(/^\/api/, "") },
    },
  },
  test: {
    name: "dashboard",
    environment: "jsdom",
    setupFiles: ["./src/test-setup.ts"],
  },
});
