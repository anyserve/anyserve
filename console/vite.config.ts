import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import zlib from "node:zlib";
import { defineConfig, loadEnv, type Plugin } from "vite";
import react from "@vitejs/plugin-react";

const DUCKDB_EH_WASM_PATTERN = /^duckdb-eh-.*\.wasm$/;
const TEXT_ASSET_PATTERN = /\.(?:m?js|css|json|html|map)$/;
const consoleDir = path.dirname(fileURLToPath(import.meta.url));
const anyserveProtoPath = [
  path.resolve(consoleDir, "../deploy/cloudflare/src/native/proto.ts"),
  path.resolve(consoleDir, "../src/native/proto.ts"),
].find((p) => fs.existsSync(p)) ?? path.resolve(consoleDir, "../deploy/cloudflare/src/native/proto.ts");

function collectTextFiles(dir: string, recursive: boolean): string[] {
  const out: string[] = [];
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (recursive && entry.isDirectory()) out.push(...collectTextFiles(full, true));
    else if (entry.isFile() && TEXT_ASSET_PATTERN.test(entry.name)) out.push(full);
  }
  return out;
}

function gzipDuckdbWasmPlugin(): Plugin {
  const defaultOutDir = path.resolve(consoleDir, "dist");
  return {
    name: "anyserve-gzip-duckdb-wasm",
    apply: "build",
    writeBundle(outputOptions) {
      if (process.env.ANYSERVE_BUNDLE_GZIP_WASM === "0") return;
      const outDir = outputOptions.dir ?? defaultOutDir;
      const assetsDir = path.join(outDir, "assets");
      if (!fs.existsSync(assetsDir)) return;
      const wasmFiles = fs.readdirSync(assetsDir).filter((n) => DUCKDB_EH_WASM_PATTERN.test(n));
      if (!wasmFiles.length) return;

      const rewrites = wasmFiles.map((filename) => {
        const wasmPath = path.join(assetsDir, filename);
        fs.writeFileSync(`${wasmPath}.bin`, zlib.gzipSync(fs.readFileSync(wasmPath), { level: 9 }));
        fs.unlinkSync(wasmPath);
        return { pattern: new RegExp(`${filename.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}(?!\\.bin)`, "g"), replacement: `${filename}.bin` };
      });

      for (const filePath of [...collectTextFiles(assetsDir, true), ...collectTextFiles(outDir, false)]) {
        const original = fs.readFileSync(filePath, "utf8");
        let updated = original;
        for (const { pattern, replacement } of rewrites) updated = updated.replace(pattern, replacement);
        if (updated !== original) fs.writeFileSync(filePath, updated, "utf8");
      }
    },
  };
}

export default defineConfig(({ mode }) => {
  const target = loadEnv(mode, ".", "").ANYSERVE_CONSOLE_PROXY_TARGET || "http://127.0.0.1:3001";
  return {
    plugins: process.env.ANYSERVE_BUNDLE_GZIP_WASM === "0" ? [react()] : [react(), gzipDuckdbWasmPlugin()],
    resolve: { alias: { "@anyserve/proto": anyserveProtoPath } },
    worker: { format: "es" },
    server: { proxy: { "/api": target, "/healthz": target, "/rpc": target, "/ws": { target, ws: true } } },
  };
});
