import { copyFileSync, existsSync, mkdirSync, readdirSync, rmSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const repoRoot = resolve(root, '..');
const publicDir = resolve(root, 'public');
const docsAssetsDir = resolve(repoRoot, 'docs', 'assets');
const publicAssetsDir = resolve(publicDir, 'assets');

mkdirSync(publicDir, { recursive: true });

for (const name of ['install.sh', 'install.ps1']) {
  const src = resolve(repoRoot, 'scripts', name);
  const dst = resolve(publicDir, name);
  copyFileSync(src, dst);
}

rmSync(publicAssetsDir, { recursive: true, force: true });
mkdirSync(publicAssetsDir, { recursive: true });

let assetCount = 0;
if (existsSync(docsAssetsDir)) {
  for (const entry of readdirSync(docsAssetsDir, { withFileTypes: true })) {
    if (!entry.isFile()) continue;
    copyFileSync(resolve(docsAssetsDir, entry.name), resolve(publicAssetsDir, entry.name));
    assetCount += 1;
  }
}

console.log(`Synced installer scripts and ${assetCount} media assets into website/public/.`);
