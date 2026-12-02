import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const dir = path.dirname(fileURLToPath(import.meta.url));
const webDist = path.resolve(dir, "../web/dist");
const targetAssets = path.resolve(dir, "app/src/main/assets/web");

if (!fs.existsSync(path.join(webDist, "index.html"))) {
  console.error(`Missing built web bundle at ${webDist}. Run 'pnpm --filter @t3tools/web build' first.`);
  process.exit(1);
}

fs.rmSync(targetAssets, { recursive: true, force: true });
fs.mkdirSync(targetAssets, { recursive: true });
fs.cpSync(webDist, targetAssets, { recursive: true });
console.log(`Synced ${webDist} -> ${targetAssets}`);
