import { execFileSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const scriptsDir = path.dirname(fileURLToPath(import.meta.url));
const webRoot = path.resolve(scriptsDir, "..");
const repoRoot = path.resolve(webRoot, "..");
const tmpDir = path.join(repoRoot, ".tmp");
const schemaPath = path.join(tmpDir, "openapi-v2.json");
const outputPath = path.join(webRoot, "src", "lib", "api-schema.generated.ts");

fs.mkdirSync(tmpDir, { recursive: true });

const pythonBin = fs.existsSync(path.join(repoRoot, ".venv", "bin", "python"))
  ? path.join(repoRoot, ".venv", "bin", "python")
  : "python3";

const openapiJson = execFileSync(
  pythonBin,
  ["-c", "import json; from app.main import app; print(json.dumps(app.openapi(), ensure_ascii=False))"],
  { cwd: repoRoot, encoding: "utf-8", maxBuffer: 64 * 1024 * 1024 },
);

fs.writeFileSync(schemaPath, openapiJson, "utf-8");

const openapiTsBin = path.join(webRoot, "node_modules", ".bin", "openapi-typescript");
execFileSync(openapiTsBin, [schemaPath, "-o", outputPath], {
  cwd: webRoot,
  stdio: "inherit",
});

fs.unlinkSync(schemaPath);
console.log(`Generated ${path.relative(repoRoot, outputPath)}`);
