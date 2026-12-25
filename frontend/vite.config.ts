import { fileURLToPath } from "node:url";
import tailwindcss from "@tailwindcss/vite";
import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

// `npm run dev` proxies to a running lab, so the page always uses relative URLs.
const lab = `http://127.0.0.1:${process.env.BB_PORT ?? 18081}`;

export default defineConfig({
  plugins: [react(), tailwindcss()],
  resolve: { alias: { "@": fileURLToPath(new URL("./src", import.meta.url)) } },
  build: { chunkSizeWarningLimit: 900 },
  server: { host: "127.0.0.1", proxy: { "/api": lab, "/ws": { target: lab, ws: true } } },
});
