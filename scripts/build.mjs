// Build: copy static files to dist/ and bake the API base URL from
// VITE_API_URL (set this in Vercel to the deployed cluster service URL).
// Local default: http://localhost:8080
import { cpSync, mkdirSync, writeFileSync, rmSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const dist = join(root, 'dist');
const apiUrl = process.env.VITE_API_URL || 'http://localhost:8080';

rmSync(dist, { recursive: true, force: true });
mkdirSync(dist, { recursive: true });
cpSync(join(root, 'index.html'), join(dist, 'index.html'));
cpSync(join(root, 'src'), join(dist, 'src'), { recursive: true });
writeFileSync(join(dist, 'src', 'config.js'),
  `// Generated at build time from VITE_API_URL — do not edit dist directly.\nwindow.__QUORUM_API_URL__ = ${JSON.stringify(apiUrl)};\n`);
console.log(`Built dist/ with API URL: ${apiUrl}`);
