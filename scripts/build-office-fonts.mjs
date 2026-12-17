import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import zlib from 'node:zlib';

const scriptsDir = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(scriptsDir, '..');
const outRoot = path.join(repoRoot, 'public', 'office-fonts');
const CJK_CHUNK_SIZE = 200 * 1024;

const sourceDir = process.argv[2];
if (!sourceDir) {
  console.error('用法：node scripts/build-office-fonts.mjs <字体库目录>');
  process.exit(1);
}
if (!fs.existsSync(sourceDir)) {
  console.error(`字体库目录不存在：${sourceDir}`);
  process.exit(1);
}

/** 去重后的 15 个源字面（12 个字体族）：方正取 GBK/简繁超集，宋体从 TTC 提取 face 0，Times New Roman 单文件直压 WOFF2。 */
const FONT_ENTRIES = [
  {
    slug: 'fangsong-gb2312',
    file: '仿宋_GB2312.ttf',
    weight: 400,
    style: 'normal',
    families: ['仿宋_GB2312', 'FangSong_GB2312'],
  },
  {
    slug: 'kaiti-gb2312',
    file: '楷体_GB2312.ttf',
    weight: 400,
    style: 'normal',
    families: ['楷体_GB2312', 'KaiTi_GB2312'],
  },
  {
    slug: 'fangsong',
    file: '仿宋.ttf',
    weight: 400,
    style: 'normal',
    families: ['仿宋', 'FangSong'],
  },
  {
    slug: 'kaiti',
    file: '楷体.ttf',
    weight: 400,
    style: 'normal',
    families: ['楷体', 'KaiTi'],
  },
  {
    slug: 'simsun',
    file: '宋体.ttc',
    ttcIndex: 0,
    weight: 400,
    style: 'normal',
    families: ['宋体', 'SimSun', 'NSimSun'],
  },
  {
    slug: 'simhei',
    file: '黑体.ttf',
    weight: 400,
    style: 'normal',
    families: ['黑体', 'SimHei'],
  },
  {
    slug: 'fz-xiaobiaosong',
    file: '方正小标宋_GBK.ttf',
    weight: 400,
    style: 'normal',
    families: ['方正小标宋_GBK', '方正小标宋简体'],
  },
  {
    slug: 'fz-dabiaosong',
    file: '方正大标宋简繁.ttf',
    weight: 400,
    style: 'normal',
    families: ['方正大标宋简繁', '方正大标宋简体'],
  },
  {
    slug: 'fz-fangsong',
    file: '方正仿宋_GBK.ttf',
    weight: 400,
    style: 'normal',
    families: ['方正仿宋_GBK', '方正仿宋简体'],
  },
  {
    slug: 'fz-kaiti',
    file: '方正楷体_GBK.ttf',
    weight: 400,
    style: 'normal',
    families: ['方正楷体_GBK', '方正楷体简体'],
  },
  {
    slug: 'fz-hei',
    file: '方正黑体_GBK.ttf',
    weight: 400,
    style: 'normal',
    families: ['方正黑体_GBK', '方正黑体简体'],
  },
  {
    slug: 'times-new-roman/regular',
    file: path.join('Times New Roman', 'times.ttf'),
    singleFile: true,
    weight: 400,
    style: 'normal',
    families: ['Times New Roman', 'TimesNewRomanPSMT'],
  },
  {
    slug: 'times-new-roman/bold',
    file: path.join('Times New Roman', 'timesbd.ttf'),
    singleFile: true,
    weight: 700,
    style: 'normal',
    families: ['Times New Roman', 'TimesNewRomanPS-BoldMT'],
  },
  {
    slug: 'times-new-roman/italic',
    file: path.join('Times New Roman', 'timesi.ttf'),
    singleFile: true,
    weight: 400,
    style: 'italic',
    families: ['Times New Roman', 'TimesNewRomanPS-ItalicMT'],
  },
  {
    slug: 'times-new-roman/bold-italic',
    file: path.join('Times New Roman', 'timesbi.ttf'),
    singleFile: true,
    weight: 700,
    style: 'italic',
    families: ['Times New Roman', 'TimesNewRomanPS-BoldItalicMT'],
  },
];

async function loadFontSplit() {
  const target = process.env.CN_FONT_SPLIT_MODULE ?? 'cn-font-split';
  const specifier =
    target.startsWith('/') || target.startsWith('.')
      ? pathToFileURL(path.resolve(target)).href
      : target;
  const mod = await import(specifier);
  const fn = mod.fontSplit ?? mod.default;
  if (typeof fn !== 'function') {
    throw new Error(`未能从 ${target} 加载 fontSplit 函数`);
  }
  return fn;
}

function extractTtcFace(ttcPath, faceIndex, dstPath) {
  execFileSync(
    'uvx',
    [
      '--from',
      'fonttools',
      'python',
      '-c',
      'import sys; from fontTools.ttLib import TTCollection; TTCollection(sys.argv[1]).fonts[int(sys.argv[2])].save(sys.argv[3])',
      ttcPath,
      String(faceIndex),
      dstPath,
    ],
    { stdio: 'inherit' },
  );
}

function compressSingleWoff2(srcTtfPath, dstWoff2Path) {
  execFileSync(
    'uvx',
    [
      '--from',
      'fonttools',
      '--with',
      'brotli',
      'python',
      '-c',
      'import sys; from fontTools.ttLib import TTFont; f = TTFont(sys.argv[1]); f.flavor = "woff2"; f.save(sys.argv[2])',
      srcTtfPath,
      dstWoff2Path,
    ],
    { stdio: 'inherit' },
  );
}

function parseResultCss(cssText) {
  const slices = [];
  const blockRe = /@font-face\s*\{([^}]*)\}/g;
  for (const match of cssText.matchAll(blockRe)) {
    const body = match[1];
    const urlMatch = body.match(/url\(\s*["']?\.\/([^"')]+?\.woff2)["']?\s*\)/i);
    if (!urlMatch) continue;
    const rangeMatch = body.match(/unicode-range\s*:\s*([^;]+)/i);
    slices.push({
      file: urlMatch[1],
      unicodeRange: rangeMatch ? rangeMatch[1].replace(/\s+/g, '') : '',
    });
  }
  return slices;
}

function formatMb(bytes) {
  return `${(bytes / (1024 * 1024)).toFixed(2)} MB`;
}

async function main() {
  const fontSplit = await loadFontSplit();
  const tempFiles = [];

  try {
    fs.rmSync(outRoot, { recursive: true, force: true });
    fs.mkdirSync(outRoot, { recursive: true });

    /** @type {Map<string, string[]>} */
    const cssLinesBySlug = new Map();
    const pushCssLine = (entrySlug, line) => {
      const groupSlug = entrySlug.split('/')[0];
      let list = cssLinesBySlug.get(groupSlug);
      if (!list) {
        list = [];
        cssLinesBySlug.set(groupSlug, list);
      }
      list.push(line);
    };
    let totalRawBytes = 0;
    let totalWoff2Bytes = 0;
    let totalSlices = 0;

    for (const entry of FONT_ENTRIES) {
      const srcPath = path.join(sourceDir, entry.file);
      if (!fs.existsSync(srcPath)) {
        throw new Error(`缺少源字体文件：${srcPath}`);
      }

      if (entry.singleFile) {
        const rawBytes = fs.statSync(srcPath).size;
        totalRawBytes += rawBytes;

        const relWoff2 = `${entry.slug}.woff2`;
        const dstPath = path.join(outRoot, relWoff2);
        fs.mkdirSync(path.dirname(dstPath), { recursive: true });
        compressSingleWoff2(srcPath, dstPath);

        const woff2Bytes = fs.statSync(dstPath).size;
        totalWoff2Bytes += woff2Bytes;
        totalSlices += 1;

        for (const family of entry.families) {
          const escapedFamily = family.replace(/\\/g, '\\\\').replace(/'/g, "\\'");
          pushCssLine(
            entry.slug,
            `@font-face{font-family:'${escapedFamily}';font-style:${entry.style};font-weight:${entry.weight};font-display:swap;src:url('./${relWoff2}') format('woff2');}`,
          );
        }

        const ratio = ((1 - woff2Bytes / rawBytes) * 100).toFixed(1);
        console.log(
          `[ok] ${entry.slug.padEnd(28)} ${formatMb(rawBytes).padStart(8)} -> ${formatMb(woff2Bytes).padStart(8)} (-${ratio}%) |   1 file   | aliases: ${entry.families.join(', ')}`,
        );
        continue;
      }

      let ttfPath = srcPath;
      if (entry.ttcIndex !== undefined) {
        ttfPath = path.join(os.tmpdir(), `office-font-${entry.slug}-${process.pid}.ttf`);
        tempFiles.push(ttfPath);
        extractTtcFace(srcPath, entry.ttcIndex, ttfPath);
      }

      const input = new Uint8Array(fs.readFileSync(ttfPath));
      const rawBytes = input.byteLength;
      totalRawBytes += rawBytes;

      const entryOutDir = path.join(outRoot, entry.slug);
      fs.mkdirSync(entryOutDir, { recursive: true });

      await fontSplit({
        input,
        outDir: entryOutDir,
        chunkSize: CJK_CHUNK_SIZE,
        testHtml: false,
        silent: true,
      });

      const resultCssPath = path.join(entryOutDir, 'result.css');
      if (!fs.existsSync(resultCssPath)) {
        throw new Error(`未生成 result.css：${entry.slug}`);
      }

      const slices = parseResultCss(fs.readFileSync(resultCssPath, 'utf-8'));
      if (slices.length === 0) {
        throw new Error(`字体切片数为 0：${entry.slug}`);
      }

      let entryWoff2Bytes = 0;
      const actualWoff2 = new Set();
      for (const name of fs.readdirSync(entryOutDir)) {
        const full = path.join(entryOutDir, name);
        if (name.endsWith('.woff2')) {
          actualWoff2.add(name);
          entryWoff2Bytes += fs.statSync(full).size;
        } else {
          fs.rmSync(full, { recursive: true, force: true });
        }
      }

      for (const slice of slices) {
        if (!actualWoff2.has(slice.file)) {
          throw new Error(`CSS 引用的分片不存在：${entry.slug}/${slice.file}`);
        }
      }

      totalWoff2Bytes += entryWoff2Bytes;
      totalSlices += slices.length;

      for (const family of entry.families) {
        const escapedFamily = family.replace(/\\/g, '\\\\').replace(/'/g, "\\'");
        for (const slice of slices) {
          const rangeRule = slice.unicodeRange ? `unicode-range:${slice.unicodeRange};` : '';
          pushCssLine(
            entry.slug,
            `@font-face{font-family:'${escapedFamily}';font-style:${entry.style};font-weight:${entry.weight};font-display:swap;src:url('./${entry.slug}/${slice.file}') format('woff2');${rangeRule}}`,
          );
        }
      }

      const ratio = ((1 - entryWoff2Bytes / rawBytes) * 100).toFixed(1);
      console.log(
        `[ok] ${entry.slug.padEnd(28)} ${formatMb(rawBytes).padStart(8)} -> ${formatMb(entryWoff2Bytes).padStart(8)} (-${ratio}%) | ${String(slices.length).padStart(3)} slices | aliases: ${entry.families.join(', ')}`,
      );
    }

    let totalCssBytes = 0;
    let totalCssGzipBytes = 0;
    console.log('');
    for (const [groupSlug, lines] of cssLinesBySlug) {
      const cssPath = path.join(outRoot, `${groupSlug}.css`);
      const cssText = `${lines.join('\n')}\n`;
      fs.writeFileSync(cssPath, cssText, 'utf-8');
      const cssBytes = Buffer.byteLength(cssText, 'utf-8');
      const cssGzipBytes = zlib.gzipSync(cssText).byteLength;
      totalCssBytes += cssBytes;
      totalCssGzipBytes += cssGzipBytes;
      console.log(
        `[css] ${(groupSlug + '.css').padEnd(24)} ${(cssBytes / 1024).toFixed(1).padStart(6)} KB (gzip ${(cssGzipBytes / 1024).toFixed(1).padStart(5)} KB) | ${lines.length} rules`,
      );
    }

    const totalRatio = ((1 - totalWoff2Bytes / totalRawBytes) * 100).toFixed(1);
    console.log('');
    console.log(
      `总计：${FONT_ENTRIES.length} 个字面 | ${totalSlices} 个 woff2 文件 | ${formatMb(totalRawBytes)} -> ${formatMb(totalWoff2Bytes)} (-${totalRatio}%) | ${cssLinesBySlug.size} 个独立 CSS 共 ${(totalCssBytes / 1024).toFixed(1)} KB (gzip ${(totalCssGzipBytes / 1024).toFixed(1)} KB)`,
    );
  } finally {
    for (const file of tempFiles) {
      if (fs.existsSync(file)) fs.unlinkSync(file);
    }
  }
}

await main();
