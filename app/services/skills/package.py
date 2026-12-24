"""Skill 不可变能力包的纯领域解析、校验、规范化打包与内容寻址只读缓存（零数据库、零跨服务依赖）。"""

from collections.abc import Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from datetime import date, datetime
import hashlib
import io
import json
import mimetypes
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import stat
from typing import Any
import unicodedata
from uuid import uuid4
import zipfile

import yaml

from app.core.enums.skill import SkillFileKind
from app.core.settings import SKILL_PACKAGE_CACHE_SUBDIR, resolve_sandbox_root

NAME_RE = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")
MAX_NAME_LENGTH, MAX_DESCRIPTION_LENGTH, MAX_PACKAGE_FILES, MAX_WRAPPER_DEPTH = 64, 1024, 128, 5
MAX_PACKAGE_BYTES, MAX_RESOURCE_BYTES, MAX_TEXT_BYTES = 32 * 1024 * 1024, 10 * 1024 * 1024, 2 * 1024 * 1024
_CANONICAL_ZIP_TIME = (2026, 1, 1, 0, 0, 0)
_FRONTMATTER_RE = re.compile(r"\A---[ \t]*\r?\n(.*?)\r?\n---[ \t]*(?:\r?\n|\Z)", re.DOTALL)
_MD_LINK_RE = re.compile(r"\]\(([^\s)]+)\)")
SCRIPT_SUFFIXES = frozenset({".py", ".sh"})
_IGNORED_DIRS, _IGNORED_LEAVES = frozenset({"__MACOSX", "__pycache__"}), frozenset({"thumbs.db", "desktop.ini"})
_T = "text/plain"
_OO = "application/vnd.openxmlformats-officedocument."
TEXT_MEDIA_TYPES: dict[str, str] = dict.fromkeys(
    ".txt .ini .cfg .conf .rst .j2 .jinja .jinja2 .ps1 .bat .rb .go .rs .java .c .h .cpp .graphql .proto .tex".split(), _T
)
TEXT_MEDIA_TYPES |= dict.fromkeys((".sh", ".bash", ".zsh"), "text/x-shellscript") | dict.fromkeys((".yaml", ".yml"), "application/yaml")
TEXT_MEDIA_TYPES |= dict.fromkeys(".xml .xsd .xsl .xslt .rng .dtd".split(), "application/xml") | dict.fromkeys((".js", ".mjs", ".cjs"), "text/javascript")
TEXT_MEDIA_TYPES |= {".md": "text/markdown", ".py": "text/x-python", ".json": "application/json", ".toml": "application/toml", ".csv": "text/csv"}
TEXT_MEDIA_TYPES |= {".sql": "application/sql", ".tsv": "text/tab-separated-values", ".html": "text/html", ".css": "text/css"}
TEXT_MEDIA_TYPES |= {".jsx": "text/jsx", ".ts": "text/typescript", ".tsx": "text/tsx", ".svg": "image/svg+xml"}
_ASSET_OVERRIDES: dict[str, str] = {".docx": f"{_OO}wordprocessingml.document", ".xlsx": f"{_OO}spreadsheetml.sheet"}
_ASSET_OVERRIDES |= {".pptx": f"{_OO}presentationml.presentation", ".ico": "image/x-icon", ".webp": "image/webp"}
_ASSET_OVERRIDES |= {".ttf": "font/ttf", ".otf": "font/otf", ".woff": "font/woff", ".woff2": "font/woff2"}
_ASSET_OVERRIDES |= {".gz": "application/gzip", ".sqlite": "application/vnd.sqlite3", ".parquet": "application/vnd.apache.parquet"}
TEMPLATE_SKILL_MD = (
    "---\nname: example-skill\ndescription: 简要说明何时以及如何触发该技能\n---\n\n# 执行指南\n\n写明工作流步骤、关键约束与预期输出。\n\n"
    "- 详细规范见 [参考手册](references/guide.md)\n- 可使用沙箱提供的工具运行 Python 脚本 `scripts/validate.py`\n"
)


@dataclass(frozen=True, slots=True)
class SkillFrontmatter:
    name: str
    description: str
    allowed_tools: tuple[str, ...]
    extra_metadata: dict[str, Any]
    body: str
    display_name: str | None = None


@dataclass(frozen=True, slots=True)
class ParsedSkillPackage:
    frontmatter: SkillFrontmatter
    manifest: list[dict[str, Any]]
    content_hash: str
    canonical_zip: bytes
    has_scripts: bool
    file_count: int
    total_bytes: int
    warnings: tuple[str, ...]


def normalize_package_path(path: str, *, allow_hidden: bool = False) -> str:
    v = unicodedata.normalize("NFC", path)
    bad = any(not p or (p in {".", ".."} if allow_hidden else p.startswith(".")) or ":" in p or len(p) > 128 for p in v.split("/"))
    if not v or len(v) > 255 or PurePosixPath(v).as_posix() != v or "\\" in v or v.startswith("/") or bad or any(ord(c) < 32 or ord(c) == 127 for c in v):
        raise ValueError("文件路径必须是无隐藏项、无目录跳转的相对路径")
    return v


def _json_safe(v: Any) -> Any:
    if isinstance(v, (datetime, date)):
        return v.isoformat()
    if isinstance(v, list):
        return [_json_safe(i) for i in v]
    if isinstance(v, dict):
        return {str(k): _json_safe(x) for k, x in v.items()}
    return v if (v is None or isinstance(v, (bool, int, float, str))) else str(v)


def _parse_frontmatter(markdown: str) -> SkillFrontmatter:
    if (match := _FRONTMATTER_RE.match(markdown)) is None:
        raise ValueError("SKILL.md 必须以 YAML frontmatter 开头")
    raw = match.group(1)
    try:
        if any(isinstance(t, (yaml.tokens.AliasToken, yaml.tokens.AnchorToken)) for t in yaml.scan(raw)):
            raise ValueError("SKILL.md 元数据不支持 YAML 锚点和别名")
        meta = yaml.safe_load(raw)
    except yaml.YAMLError as exc:
        raise ValueError("SKILL.md 元数据不是有效 YAML") from exc
    if not isinstance(meta, dict):
        raise ValueError("SKILL.md 元数据必须是对象")
    name, desc, raw_allowed = meta.get("name"), meta.get("description"), meta.get("allowed-tools")
    if not isinstance(name, str) or len(name) > MAX_NAME_LENGTH or not NAME_RE.fullmatch(name):
        raise ValueError("Skill 名称须由小写字母、数字和单个连字符组成，最多 64 字符")
    if not isinstance(desc, str) or not desc.strip() or len(desc) > MAX_DESCRIPTION_LENGTH:
        raise ValueError("Skill 描述不能为空且最多 1024 字符")
    if raw_allowed is None:
        allowed: list[str] = []
    elif isinstance(raw_allowed, str):
        allowed = [p for p in re.split(r"[\s,]+", raw_allowed.strip()) if p]
    elif isinstance(raw_allowed, list) and all(isinstance(x, str) and x.strip() for x in raw_allowed):
        allowed = [x.strip() for x in raw_allowed]
    else:
        raise ValueError("SKILL.md allowed-tools 必须是字符串或非空字符串列表")
    raw_display = meta.get("display_name") or meta.get("display-name") or meta.get("title")
    display_name = raw_display.strip()[:128] if isinstance(raw_display, str) and raw_display.strip() else None
    extra = {str(k): _json_safe(v) for k, v in meta.items() if k not in {"name", "description", "allowed-tools"}}
    return SkillFrontmatter(name, desc.strip(), tuple(dict.fromkeys(allowed)), extra, markdown[match.end() :].lstrip("\r\n"), display_name=display_name)


def pack_package_zip(files: Mapping[str, str | bytes], *, root_prefix: str = "") -> bytes:
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for path, content in sorted(files.items()):
            info = zipfile.ZipInfo(filename=f"{root_prefix}{normalize_package_path(path)}", date_time=_CANONICAL_ZIP_TIME)
            info.compress_type, info.external_attr = zipfile.ZIP_DEFLATED, (stat.S_IFREG | 0o644) << 16
            zf.writestr(info, content.encode("utf-8") if isinstance(content, str) else content)
    return out.getvalue()


def pack_skill_dir_zip(skill_dir: Path) -> bytes:
    if not (skill_dir / "SKILL.md").is_file():
        raise ValueError(f"缺少 SKILL.md: {skill_dir}")
    files: dict[str, bytes] = {}
    for entry in sorted(skill_dir.rglob("*")):
        if entry.is_symlink() or not entry.is_file():
            continue
        rel = entry.relative_to(skill_dir)
        if any(part.startswith(".") or part in _IGNORED_DIRS for part in rel.parts) or entry.name.lower() in _IGNORED_LEAVES:
            continue
        files[rel.as_posix()] = entry.read_bytes()
    return pack_package_zip(files, root_prefix=f"{skill_dir.name}/")


def build_starter_template_zip() -> bytes:
    files = {"SKILL.md": TEMPLATE_SKILL_MD, "references/guide.md": "# 参考资料\n\n在此记录任务按需查阅的业务规范、口径说明或模板示例。\n"}
    files |= {"scripts/validate.py": 'import json, sys\nprint(json.dumps({"valid": bool(json.load(sys.stdin))}))\n'}
    files |= {"assets/README.md": "# 静态资产\n\n在此存放模板、Schema 或二进制素材，通过 load_skill 激活后将在沙箱 `/skills/<skill>/assets/` 只读可用。\n"}
    return pack_package_zip(files, root_prefix="example-skill/")


def unpack_package_zip(data: bytes) -> dict[str, bytes]:
    if not data or len(data) > MAX_PACKAGE_BYTES:
        raise ValueError("ZIP 文件不能为空" if not data else "ZIP 最多 32 MiB")
    result, keys, total = {}, set(), 0
    with zipfile.ZipFile(io.BytesIO(data)) as zf:
        if len(entries := zf.infolist()) > MAX_PACKAGE_FILES * 4:
            raise ValueError("ZIP 文件数或解压总量超过限制")
        dirs, files = set(), []
        for item in entries:
            if stat.S_IFMT(item.external_attr >> 16) not in {0, stat.S_IFREG, stat.S_IFDIR} or item.flag_bits & 1:
                raise ValueError("ZIP 不支持加密、符号链接或特殊文件")
            if not (raw_name := item.filename.rstrip("/")):
                continue
            parts = (safe := normalize_package_path(raw_name, allow_hidden=True)).split("/")
            leaf, low = parts[-1], parts[-1].lower()
            if _IGNORED_DIRS & set(parts) or leaf == ".DS_Store" or leaf.startswith("._") or low in _IGNORED_LEAVES or low.endswith((".pyc", ".pyo")):
                continue
            if any(p.startswith(".") for p in parts):
                raise ValueError("文件路径必须是无隐藏项、无目录跳转的相对路径")
            (dirs.add(safe) if item.is_dir() else files.append((item, safe)))
        if not files or len(files) > MAX_PACKAGE_FILES or sum(i.file_size for i, _ in files) > MAX_PACKAGE_BYTES:
            raise ValueError("ZIP 不能为空，必须包含 SKILL.md" if not files else "ZIP 文件数或解压总量超过限制")
        names, prefix, depth = {p for _, p in files}, "", 0
        while f"{prefix}SKILL.md" not in names:
            if depth >= MAX_WRAPPER_DEPTH:
                raise ValueError(f"ZIP 目录嵌套超过 {MAX_WRAPPER_DEPTH} 层，未找到 SKILL.md")
            rels = [n.removeprefix(prefix) for n in names]
            if any("/" not in r for r in rels) or len(roots := {r.split("/", 1)[0] for r in rels}) != 1:
                raise ValueError("ZIP 根目录缺少 SKILL.md" if any("/" not in r for r in rels) else "ZIP 必须包含单一 Skill 根目录和 SKILL.md")
            prefix, depth = f"{prefix}{next(iter(roots))}/", depth + 1
        if prefix and any(not (prefix.startswith(f"{d}/") or f"{d}/".startswith(prefix)) for d in dirs):
            raise ValueError("ZIP 必须包含单一 Skill 根目录和 SKILL.md")
        for item, clean in files:
            if (rel := clean.removeprefix(prefix)) in result or item.file_size > MAX_RESOURCE_BYTES:
                raise ValueError("ZIP 包含重复路径或超大文件")
            with zf.open(item, "r") as s:
                raw = s.read(MAX_RESOURCE_BYTES + 1)
            if len(raw) > MAX_RESOURCE_BYTES or (total := total + len(raw)) > MAX_PACKAGE_BYTES:
                raise ValueError("Skill 单文件最多 10 MiB" if len(raw) > MAX_RESOURCE_BYTES else "Skill 包最多 128 个文件，总大小最多 32 MiB")
            if (cf := rel.casefold()) in keys:
                raise ValueError("文件名不区分大小写，包中存在重复路径")
            keys.add(cf)
            result[rel] = raw
    if any(any("/".join(parts[:i]) in keys for i in range(1, len(parts))) for key in keys if (parts := key.split("/"))):
        raise ValueError("文件与目录路径冲突")
    return result


def parse_skill_zip(raw_zip: bytes) -> ParsedSkillPackage:
    files, text_bodies, manifest, has_scripts, total_bytes = unpack_package_zip(raw_zip), {}, [], False, 0
    for path in sorted(files):
        data, suffix = files[path], PurePosixPath(path).suffix.lower()
        total_bytes, is_script, decoded = total_bytes + len(data), path.startswith("scripts/") and suffix in SCRIPT_SUFFIXES, None
        if suffix == ".md" or is_script:
            if len(data) > MAX_TEXT_BYTES or b"\x00" in data:
                raise ValueError(f"文本文件 {path} 最多 {MAX_TEXT_BYTES // (1024 * 1024)} MiB，且不能含空字符")
            try:
                decoded = data.decode("utf-8")
            except UnicodeDecodeError as exc:
                raise ValueError(f"文本文件 {path} 必须使用 UTF-8 编码") from exc
        elif (suffix in TEXT_MEDIA_TYPES or not suffix) and len(data) <= MAX_TEXT_BYTES and b"\x00" not in data:
            with suppress(UnicodeDecodeError):
                decoded = data.decode("utf-8")
        is_text, pfx = decoded is not None, path.split("/", 1)[0]
        kind = (
            SkillFileKind.INSTRUCTION
            if path == "SKILL.md"
            else {"references": SkillFileKind.REFERENCE, "scripts": SkillFileKind.SCRIPT}.get(pfx, SkillFileKind.TEXT if is_text else SkillFileKind.ASSET)
        )
        media = (
            TEXT_MEDIA_TYPES.get(suffix, "text/plain")
            if is_text
            else (_ASSET_OVERRIDES.get(suffix) or mimetypes.guess_type(path)[0] or "application/octet-stream")
        )
        entry: dict[str, Any] = {
            "path": path,
            "bytes": len(data),
            "sha256": hashlib.sha256(data).hexdigest(),
            "is_text": is_text,
            "kind": kind.value,
            "media_type": media,
        }
        if decoded is not None:
            text_bodies[path], entry["lines"] = decoded, len(decoded.splitlines())
        has_scripts |= is_script
        manifest.append(entry)
    fm = _parse_frontmatter(text_bodies["SKILL.md"])
    dig = hashlib.sha256(json.dumps([(r["path"], r["sha256"], r["bytes"]) for r in manifest], ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()
    warnings = tuple(
        f"{p}: 引用文件 {ref} 不在包内"
        for p, txt in text_bodies.items()
        if p.endswith(".md")
        for ref in _MD_LINK_RE.findall(txt)
        if ":" not in ref and not ref.startswith("#") and (part := ref.split("#", 1)[0].strip()) and str(PurePosixPath(p).parent / part) not in files
    )
    return ParsedSkillPackage(fm, manifest, dig, pack_package_zip(files, root_prefix=f"{fm.name}/"), has_scripts, len(files), total_bytes, warnings)


def package_cache_dir(content_hash: str, *, storage_dir: str = ".run-private/tool-sandbox") -> Path:
    if re.fullmatch(r"[a-f0-9]{64}", content_hash or "") is None:
        raise ValueError("Skill 包摘要无效")
    return resolve_sandbox_root(storage_dir) / SKILL_PACKAGE_CACHE_SUBDIR / content_hash


def has_cached_package(target: Path, content_hash: str, *, expected_paths: Sequence[str] = ("SKILL.md",)) -> bool:
    if target.name != content_hash or target.is_symlink() or not target.is_dir():
        return False
    if any((e := target / normalize_package_path(rel)).is_symlink() or not e.is_file() for rel in expected_paths):
        return False
    with suppress(OSError):
        os.utime(target, None)
    return True


def materialize_package_cache(content_hash: str, canonical_zip: bytes, *, storage_dir: str = ".run-private/tool-sandbox") -> Path:
    target = package_cache_dir(content_hash, storage_dir=storage_dir)
    if has_cached_package(target, content_hash):
        return target
    target.parent.mkdir(parents=True, exist_ok=True, mode=0o755)
    with suppress(OSError):
        os.chmod(target.parent, 0o755)
    staging = target.parent / f".tmp-{uuid4().hex}"
    staging.mkdir(mode=0o755)
    try:
        with zipfile.ZipFile(io.BytesIO(canonical_zip)) as zf:
            if not (entries := [(i, normalize_package_path(i.filename)) for i in zf.infolist() if not i.is_dir()]):
                raise ValueError("ZIP 不能为空，必须包含 SKILL.md")
            prefix = "" if "SKILL.md" in {p for _, p in entries} else f"{entries[0][1].split('/', 1)[0]}/"
            for item, clean in entries:
                if prefix and not clean.startswith(prefix):
                    raise ValueError("ZIP 必须包含单一 Skill 根目录和 SKILL.md")
                dest = staging / clean.removeprefix(prefix)
                dest.parent.mkdir(parents=True, exist_ok=True, mode=0o755)
                dest.write_bytes(zf.read(item))
                os.chmod(dest, 0o444)
        for root_dir, _, _ in os.walk(staging, topdown=False):
            os.chmod(root_dir, 0o555)
        try:
            os.rename(staging, target)
        except OSError:
            if has_cached_package(target, content_hash):
                return target
            raise
        return target
    finally:
        if staging.exists():
            shutil.rmtree(
                staging,
                onexc=lambda fn, p, _e: (
                    [os.chmod(x, m) for x, m in ((Path(p).parent, 0o700), (Path(p), 0o700 if Path(p).is_dir() else 0o600)) if x.exists()],
                    fn(p),
                ),
            )


def read_cached_file_bytes(package_dir: Path, rel_path: str) -> bytes:
    clean = normalize_package_path(rel_path)
    if (target := package_dir / clean).is_symlink() or not target.is_file():
        raise FileNotFoundError(f"文件不存在：{clean}")
    return target.read_bytes()
