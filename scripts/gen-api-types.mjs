import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const scriptsDir = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(scriptsDir, '..');
const yPointRoot = path.resolve(repoRoot, '..', 'y-point');
const outputPath = path.join(repoRoot, 'src', 'api', 'schema.generated.ts');
const tmpSchemaPath = path.join(os.tmpdir(), `ypoint-openapi-${process.pid}.json`);

async function loadOpenApiJson() {
  const file = process.env.OPENAPI_FILE;
  if (file) {
    return fs.readFileSync(file, 'utf-8');
  }
  const url = process.env.OPENAPI_URL;
  if (url) {
    const res = await fetch(url);
    if (!res.ok) throw new Error(`拉取 ${url} 失败：HTTP ${res.status}`);
    return res.text();
  }
  const pythonBin = fs.existsSync(path.join(yPointRoot, '.venv', 'bin', 'python'))
    ? path.join(yPointRoot, '.venv', 'bin', 'python')
    : 'python3';
  return execFileSync(
    pythonBin,
    [
      '-c',
      'import json; from app.main import app; print(json.dumps(app.openapi(), ensure_ascii=False))',
    ],
    { cwd: yPointRoot, encoding: 'utf-8', maxBuffer: 64 * 1024 * 1024 },
  );
}

try {
  const openapiJson = await loadOpenApiJson();
  fs.writeFileSync(tmpSchemaPath, openapiJson, 'utf-8');
  const openapiTsBin = path.join(repoRoot, 'node_modules', '.bin', 'openapi-typescript');
  execFileSync(openapiTsBin, [tmpSchemaPath, '-o', outputPath], {
    cwd: repoRoot,
    stdio: 'inherit',
  });
  console.log(`Generated ${path.relative(repoRoot, outputPath)}`);
} finally {
  if (fs.existsSync(tmpSchemaPath)) fs.unlinkSync(tmpSchemaPath);
}
