import { readdirSync, readFileSync, statSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const scriptsDir = path.dirname(fileURLToPath(import.meta.url));
const srcRoot = path.resolve(scriptsDir, "../src");

const ALLOWED_ROOT_FILES = new Set(["main.tsx", "App.tsx", "ThemeProvider.tsx"]);
const ALLOWED_ROOT_DIRS = new Set(["components", "features", "hooks", "layout", "lib", "styles"]);
const ALLOWED_FEATURES = new Set([
  "agents",
  "auth",
  "models",
  "overview",
  "runs",
  "sessions",
  "skills",
  "tools",
  "workflows",
  "orchestration",
]);
const FORBIDDEN_FOUNDATION_TARGETS = new Set(["features", "layout", "components"]);
const IMPORT_SPEC_RE = /\b(?:from|import)\s*\(?\s*["']([^"']+)["']/g;
const RAW_CSS_COLOR_RE = /#[0-9a-fA-F]{3,8}\b|\b(?:rgba?|hsla?)\s*\(/g;

const violations = [];

function walk(dir) {
  const results = [];
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const fullPath = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      results.push(...walk(fullPath));
    } else if (entry.isFile()) {
      results.push(fullPath);
    }
  }
  return results;
}

for (const entry of readdirSync(srcRoot, { withFileTypes: true })) {
  if (entry.isFile() && !ALLOWED_ROOT_FILES.has(entry.name)) {
    violations.push(`web/src 根目录禁止平铺业务文件: src/${entry.name}`);
  } else if (entry.isDirectory() && !ALLOWED_ROOT_DIRS.has(entry.name)) {
    violations.push(`web/src 存在未登记的一级目录: src/${entry.name}`);
  }
}

const featuresRoot = path.join(srcRoot, "features");
if (statSync(featuresRoot).isDirectory()) {
  const seenDomains = new Set();
  for (const entry of readdirSync(featuresRoot, { withFileTypes: true })) {
    if (entry.isFile()) {
      violations.push(`web/src/features 根目录禁止散落文件: src/features/${entry.name}`);
      continue;
    }
    if (entry.isDirectory()) {
      seenDomains.add(entry.name);
      if (!ALLOWED_FEATURES.has(entry.name)) {
        violations.push(`web/src/features 存在未登记业务域: src/features/${entry.name}`);
        continue;
      }
      const domainDir = path.join(featuresRoot, entry.name);
      for (const child of readdirSync(domainDir, { withFileTypes: true })) {
        if (child.isDirectory()) {
          violations.push(`web/src/features/${entry.name} 禁止更深层子目录: ${child.name}`);
        }
      }
    }
  }
  for (const domain of ALLOWED_FEATURES) {
    if (!seenDomains.has(domain)) {
      violations.push(`web/src/features 缺少已登记业务域目录: ${domain}`);
    }
  }
}

for (const filePath of walk(srcRoot)) {
  const base = path.basename(filePath);
  const rel = path.relative(srcRoot, filePath).split(path.sep).join("/");
  if (base === "index.ts" || base === "index.tsx") {
    violations.push(`禁止桶式重导出文件: src/${rel}`);
  }
  if (filePath.endsWith(".ts") || filePath.endsWith(".tsx")) {
    const content = readFileSync(filePath, "utf8");
    for (const match of content.matchAll(IMPORT_SPEC_RE)) {
      if (match[1].startsWith("../")) {
        violations.push(`跨目录导入禁止使用父级相对路径（请改用 @/*）: src/${rel} -> ${match[1]}`);
      }
    }
  } else if (filePath.endsWith(".css") && rel !== "styles/design-tokens.css") {
    const lines = readFileSync(filePath, "utf8").split("\n");
    lines.forEach((line, idx) => {
      const stripped = line.replace(/\/\*.*?\*\//g, "");
      const matches = stripped.match(RAW_CSS_COLOR_RE);
      if (matches) {
        violations.push(`禁止在非 design-tokens.css 中硬编码颜色值（请使用 --yp-* 变量）: src/${rel}:${idx + 1} -> ${matches.join(", ")}`);
      }
    });
  }
}

for (const foundation of ["lib", "hooks"]) {
  const dir = path.join(srcRoot, foundation);
  for (const filePath of walk(dir)) {
    if (!filePath.endsWith(".ts") && !filePath.endsWith(".tsx")) {
      continue;
    }
    const rel = path.relative(srcRoot, filePath).split(path.sep).join("/");
    const content = readFileSync(filePath, "utf8");
    for (const match of content.matchAll(IMPORT_SPEC_RE)) {
      const spec = match[1];
      let targetRoot = null;
      if (spec.startsWith("@/")) {
        targetRoot = spec.slice(2).split("/")[0];
      } else if (spec.startsWith(".")) {
        const resolved = path.resolve(path.dirname(filePath), spec);
        const relTarget = path.relative(srcRoot, resolved).split(path.sep).join("/");
        if (!relTarget.startsWith("..")) {
          targetRoot = relTarget.split("/")[0];
        }
      }
      if (targetRoot && FORBIDDEN_FOUNDATION_TARGETS.has(targetRoot)) {
        violations.push(`基础层 ${foundation}/ 禁止反向依赖 ${targetRoot}/: src/${rel} -> ${spec}`);
      }
    }
  }
}

if (violations.length > 0) {
  console.error("前端目录架构校验失败:\n" + violations.map((item) => `  - ${item}`).join("\n"));
  process.exit(1);
}

console.log("Frontend architecture checks passed.");
