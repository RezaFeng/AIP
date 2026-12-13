# -*- coding: utf-8 -*-

"""Skill 不可变能力包的纯领域解析、校验、规范化打包与内容寻址只读缓存。

零数据库、零上层运行耦合，完全符合开放 Agent Skills（SKILL.md）标准。
"""

from collections.abc import Mapping, Sequence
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
import unicodedata
from typing import Any
from uuid import uuid4
import zipfile

import yaml

from app.core.enums.skill import SkillFileKind
from app.core.settings import (
    SKILL_MAX_IMPORT_FILES,
    SKILL_MAX_PACKAGE_BYTES,
    SKILL_PACKAGE_CACHE_SUBDIR,
    resolve_sandbox_root,
)

NAME_RE = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")
MAX_NAME_LENGTH = 64
MAX_DESCRIPTION_LENGTH = 1024
MAX_PACKAGE_FILES = 128
MAX_PACKAGE_BYTES = SKILL_MAX_PACKAGE_BYTES
MAX_IMPORT_FILES = SKILL_MAX_IMPORT_FILES
MAX_WRAPPER_DEPTH = 5
MAX_RESOURCE_BYTES = 10 * 1024 * 1024
MAX_TEXT_BYTES = 2 * 1024 * 1024
_CANONICAL_ZIP_TIME = (2026, 1, 1, 0, 0, 0)
_FRONTMATTER_RE = re.compile(r"\A---[ \t]*\r?\n(.*?)\r?\n---[ \t]*(?:\r?\n|\Z)", re.DOTALL)
_MD_LINK_RE = re.compile(r"\]\(([^\s)]+)\)")

SCRIPT_SUFFIXES = frozenset({".py", ".sh"})

TEXT_MEDIA_TYPES: dict[str, str] = {
    ".md": "text/markdown",
    ".txt": "text/plain",
    ".py": "text/x-python",
    ".sh": "text/x-shellscript",
    ".bash": "text/x-shellscript",
    ".zsh": "text/x-shellscript",
    ".json": "application/json",
    ".yaml": "application/yaml",
    ".yml": "application/yaml",
    ".toml": "application/toml",
    ".csv": "text/csv",
    ".tsv": "text/tab-separated-values",
    ".xml": "application/xml",
    ".xsd": "application/xml",
    ".xsl": "application/xml",
    ".xslt": "application/xml",
    ".rng": "application/xml",
    ".dtd": "application/xml",
    ".sql": "application/sql",
    ".html": "text/html",
    ".css": "text/css",
    ".js": "text/javascript",
    ".mjs": "text/javascript",
    ".cjs": "text/javascript",
    ".jsx": "text/jsx",
    ".ts": "text/typescript",
    ".tsx": "text/tsx",
    ".svg": "image/svg+xml",
    ".ini": "text/plain",
    ".cfg": "text/plain",
    ".conf": "text/plain",
    ".rst": "text/plain",
    ".j2": "text/plain",
    ".jinja": "text/plain",
    ".jinja2": "text/plain",
    ".ps1": "text/plain",
    ".bat": "text/plain",
    ".rb": "text/plain",
    ".go": "text/plain",
    ".rs": "text/plain",
    ".java": "text/plain",
    ".c": "text/plain",
    ".h": "text/plain",
    ".cpp": "text/plain",
    ".graphql": "text/plain",
    ".proto": "text/plain",
    ".tex": "text/plain",
}
TEXT_SUFFIXES = frozenset(TEXT_MEDIA_TYPES)

ASSET_MEDIA_TYPES: dict[str, str] = {
    ".pdf": "application/pdf",
    ".docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    ".xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    ".pptx": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
    ".doc": "application/msword",
    ".xls": "application/vnd.ms-excel",
    ".ppt": "application/vnd.ms-powerpoint",
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".webp": "image/webp",
    ".gif": "image/gif",
    ".bmp": "image/bmp",
    ".ico": "image/x-icon",
    ".ttf": "font/ttf",
    ".otf": "font/otf",
    ".woff": "font/woff",
    ".woff2": "font/woff2",
    ".zip": "application/zip",
    ".gz": "application/gzip",
    ".tar": "application/x-tar",
    ".sqlite": "application/vnd.sqlite3",
    ".db": "application/octet-stream",
    ".parquet": "application/vnd.apache.parquet",
}

TEMPLATE_SKILL_MD = (
    "---\n"
    "name: example-skill\n"
    "description: 简要说明何时以及如何触发该技能\n"
    "---\n\n"
    "# 执行指南\n\n"
    "写明工作流步骤、关键约束与预期输出。\n\n"
    "- 详细规范见 [参考手册](references/guide.md)\n"
    "- 可在沙箱中通过 `run_command` 或 `execute_python` 执行 `scripts/validate.py`\n"
)


@dataclass(frozen=True, slots=True)
class SkillFrontmatter:
    name: str
    description: str
    allowed_tools: tuple[str, ...]
    extra_metadata: dict[str, Any]
    body: str


@dataclass(frozen=True, slots=True)
class ParsedSkillPackage:
    frontmatter: SkillFrontmatter
    files: dict[str, bytes]
    manifest: list[dict[str, Any]]
    content_hash: str
    canonical_zip: bytes
    has_scripts: bool
    file_count: int
    total_bytes: int
    warnings: tuple[str, ...]


def normalize_package_path(path: str) -> str:
    """校验并规范化包内相对 POSIX 路径，拒绝目录逃逸、隐藏文件及控制字符。"""
    if not isinstance(path, str):
        raise ValueError("文件路径必须是字符串")
    value = unicodedata.normalize("NFC", path)
    parts = value.split("/")
    if (
        not value
        or len(value) > 255
        or PurePosixPath(value).as_posix() != value
        or "\\" in value
        or value.startswith("/")
        or any(not part or part.startswith(".") or ":" in part or len(part) > 128 for part in parts)
        or any(ord(char) < 32 or ord(char) == 127 for char in value)
    ):
        raise ValueError("文件路径必须是无隐藏项、无目录跳转的相对路径")
    return value


def _guess_asset_media_type(path: str) -> str:
    suffix = PurePosixPath(path).suffix.lower()
    if suffix in ASSET_MEDIA_TYPES:
        return ASSET_MEDIA_TYPES[suffix]
    guessed, _ = mimetypes.guess_type(path)
    return guessed or "application/octet-stream"


def classify_file_kind(path: str, *, is_text: bool | None = None) -> SkillFileKind:
    """按开放 Agent Skills 目录约定归类文件角色。"""
    if path == "SKILL.md":
        return SkillFileKind.INSTRUCTION
    if path.startswith("references/"):
        return SkillFileKind.REFERENCE
    if path.startswith("scripts/"):
        return SkillFileKind.SCRIPT
    text_flag = (PurePosixPath(path).suffix.lower() in TEXT_SUFFIXES) if is_text is None else is_text
    return SkillFileKind.TEXT if text_flag else SkillFileKind.ASSET


def is_executable_script_path(path: str) -> bool:
    return path.startswith("scripts/") and PurePosixPath(path).suffix.lower() in SCRIPT_SUFFIXES


def _json_safe(value: Any) -> Any:
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, list):
        return [_json_safe(item) for item in value]
    if isinstance(value, dict):
        return {str(key): _json_safe(item) for key, item in value.items()}
    return str(value)


def parse_skill_frontmatter(markdown: str) -> SkillFrontmatter:
    """解析标准 SKILL.md YAML frontmatter 与去头后的 Markdown 正文。"""
    if not isinstance(markdown, str):
        raise ValueError("SKILL.md 必须是 UTF-8 文本")
    match = _FRONTMATTER_RE.match(markdown)
    if match is None:
        raise ValueError("SKILL.md 必须以 YAML frontmatter 开头")
    raw_yaml = match.group(1)
    try:
        if any(isinstance(token, (yaml.tokens.AliasToken, yaml.tokens.AnchorToken)) for token in yaml.scan(raw_yaml)):
            raise ValueError("SKILL.md 元数据不支持 YAML 锚点和别名")
        metadata = yaml.safe_load(raw_yaml)
    except yaml.YAMLError as exc:
        raise ValueError("SKILL.md 元数据不是有效 YAML") from exc
    if not isinstance(metadata, dict):
        raise ValueError("SKILL.md 元数据必须是对象")
    name, description = metadata.get("name"), metadata.get("description")
    if not isinstance(name, str) or len(name) > MAX_NAME_LENGTH or not NAME_RE.fullmatch(name):
        raise ValueError("Skill 名称须由小写字母、数字和单个连字符组成，最多 64 字符")
    if not isinstance(description, str) or not description.strip() or len(description) > MAX_DESCRIPTION_LENGTH:
        raise ValueError("Skill 描述不能为空且最多 1024 字符")

    raw_allowed = metadata.get("allowed-tools")
    parsed_allowed: list[str] = []
    if raw_allowed is not None:
        if isinstance(raw_allowed, str):
            candidates = [part for part in re.split(r"[\s,]+", raw_allowed.strip()) if part]
        elif isinstance(raw_allowed, list) and all(isinstance(item, str) and item.strip() for item in raw_allowed):
            candidates = [item.strip() for item in raw_allowed]
        else:
            raise ValueError("SKILL.md allowed-tools 必须是字符串或非空字符串列表")
        for item in candidates:
            if item not in parsed_allowed:
                parsed_allowed.append(item)

    extra = {
        str(key): _json_safe(value)
        for key, value in metadata.items()
        if key not in {"name", "description", "allowed-tools"}
    }
    body = markdown[match.end() :].lstrip("\r\n")
    return SkillFrontmatter(
        name=name,
        description=description.strip(),
        allowed_tools=tuple(parsed_allowed),
        extra_metadata=extra,
        body=body,
    )


def compute_package_digest(manifest: Sequence[Mapping[str, Any]]) -> str:
    """基于规范化路径、SHA-256 与字节大小计算与存储位置无关的包摘要。"""
    entries = [(item["path"], item["sha256"], item["bytes"]) for item in sorted(manifest, key=lambda row: row["path"])]
    return hashlib.sha256(json.dumps(entries, ensure_ascii=False, separators=(",", ":")).encode("utf-8")).hexdigest()


def pack_package_zip(files: Mapping[str, str | bytes], *, root_prefix: str = "") -> bytes:
    """将逻辑路径映射到内容的文件集合确定性打包为可移植 ZIP。"""
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for path, content in sorted(files.items()):
            clean = normalize_package_path(path)
            info = zipfile.ZipInfo(filename=f"{root_prefix}{clean}", date_time=_CANONICAL_ZIP_TIME)
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = (stat.S_IFREG | 0o644) << 16
            payload = content.encode("utf-8") if isinstance(content, str) else content
            archive.writestr(info, payload)
    return output.getvalue()


def build_starter_template_zip() -> bytes:
    """构建符合开放 Agent Skills 标准的可导入入门模板 ZIP。"""
    return pack_package_zip(
        {
            "SKILL.md": TEMPLATE_SKILL_MD,
            "references/guide.md": "# 参考资料\n\n在此记录任务按需查阅的业务规范、口径说明或模板示例。\n",
            "scripts/validate.py": 'import json, sys\nprint(json.dumps({"valid": bool(json.load(sys.stdin))}))\n',
            "assets/README.md": "# 静态资产\n\n在此存放模板、Schema 或二进制素材，通过 load_skill 激活后将在沙箱 `/skills/<skill>/assets/` 只读可用。\n",
        },
        root_prefix="example-skill/",
    )


def _check_path_conflicts(paths: Sequence[str]) -> None:
    keys: set[str] = set()
    for path in paths:
        key = path.casefold()
        if key in keys:
            raise ValueError("文件名不区分大小写，包中存在重复路径")
        keys.add(key)
    for key in keys:
        parts = key.split("/")
        if any("/".join(parts[:idx]) in keys for idx in range(1, len(parts))):
            raise ValueError("文件与目录路径冲突")


def _validate_archive_entry_path(raw_path: str) -> str:
    """在过滤系统杂项前校验归档条目基础路径安全，防止通过系统文件名绕过目录穿越检查。"""
    if not isinstance(raw_path, str):
        raise ValueError("文件路径必须是字符串")
    value = unicodedata.normalize("NFC", raw_path)
    parts = value.split("/")
    if (
        not value
        or len(value) > 255
        or PurePosixPath(value).as_posix() != value
        or "\\" in value
        or value.startswith("/")
        or any(not part or part in {".", ".."} or ":" in part or len(part) > 128 for part in parts)
        or any(ord(char) < 32 or ord(char) == 127 for char in value)
    ):
        raise ValueError("文件路径必须是无隐藏项、无目录跳转的相对路径")
    return value


def _is_ignored_archive_entry(clean_path: str) -> bool:
    """识别操作系统压缩杂项与 Python 本地字节码缓存，避免污染不可变包或误判根目录。"""
    parts = clean_path.split("/")
    leaf = parts[-1]
    lower_leaf = leaf.lower()
    return (
        "__MACOSX" in parts
        or "__pycache__" in parts
        or leaf == ".DS_Store"
        or leaf.startswith("._")
        or lower_leaf in {"thumbs.db", "desktop.ini"}
        or lower_leaf.endswith((".pyc", ".pyo"))
    )


def unpack_package_zip(data: bytes) -> dict[str, bytes]:
    """流式有界解包标准 Skill ZIP，支持有界单链外层目录剥离与系统杂项过滤，防御压缩炸弹与路径穿越。"""
    if not data:
        raise ValueError("ZIP 文件不能为空")
    if len(data) > MAX_PACKAGE_BYTES:
        raise ValueError("ZIP 最多 32 MiB")
    result: dict[str, bytes] = {}
    total_unpacked = 0
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        entries = archive.infolist()
        if len(entries) > MAX_PACKAGE_FILES * 4:
            raise ValueError("ZIP 文件数或解压总量超过限制")
        dir_names: set[str] = set()
        file_entries: list[tuple[zipfile.ZipInfo, str]] = []
        for item in entries:
            if stat.S_IFMT(item.external_attr >> 16) not in {0, stat.S_IFREG, stat.S_IFDIR} or item.flag_bits & 1:
                raise ValueError("ZIP 不支持加密、符号链接或特殊文件")
            raw_name = item.filename.rstrip("/")
            if not raw_name:
                continue
            safe_name = _validate_archive_entry_path(raw_name)
            if _is_ignored_archive_entry(safe_name):
                continue
            clean_name = normalize_package_path(safe_name)
            if item.is_dir():
                dir_names.add(clean_name)
            else:
                file_entries.append((item, clean_name))
        if len(file_entries) > MAX_PACKAGE_FILES or sum(item.file_size for item, _ in file_entries) > MAX_PACKAGE_BYTES:
            raise ValueError("ZIP 文件数或解压总量超过限制")
        if not file_entries:
            raise ValueError("ZIP 不能为空，必须包含 SKILL.md")
        names = {path for _, path in file_entries}
        prefix = ""
        depth = 0
        while f"{prefix}SKILL.md" not in names:
            if depth >= MAX_WRAPPER_DEPTH:
                raise ValueError(f"ZIP 目录嵌套超过 {MAX_WRAPPER_DEPTH} 层，未找到 SKILL.md")
            rel_names = [name.removeprefix(prefix) for name in names]
            if any("/" not in rel for rel in rel_names):
                raise ValueError("ZIP 根目录缺少 SKILL.md")
            roots = {rel.split("/", 1)[0] for rel in rel_names}
            if len(roots) != 1:
                raise ValueError("ZIP 必须包含单一 Skill 根目录和 SKILL.md")
            prefix = f"{prefix}{next(iter(roots))}/"
            depth += 1
        if prefix:
            for directory in dir_names:
                dir_prefix = f"{directory}/"
                if not (prefix.startswith(dir_prefix) or dir_prefix.startswith(prefix)):
                    raise ValueError("ZIP 必须包含单一 Skill 根目录和 SKILL.md")
        for item, clean_name in file_entries:
            rel_path = normalize_package_path(clean_name.removeprefix(prefix))
            if rel_path in result or item.file_size > MAX_RESOURCE_BYTES:
                raise ValueError("ZIP 包含重复路径或超大文件")
            with archive.open(item, "r") as stream:
                raw = stream.read(MAX_RESOURCE_BYTES + 1)
            if len(raw) > MAX_RESOURCE_BYTES:
                raise ValueError("Skill 单文件最多 10 MiB")
            total_unpacked += len(raw)
            if len(result) + 1 > MAX_PACKAGE_FILES or total_unpacked > MAX_PACKAGE_BYTES:
                raise ValueError("Skill 包最多 128 个文件，总大小最多 32 MiB")
            result[rel_path] = raw
    _check_path_conflicts(list(result.keys()))
    return result


def inspect_package_files(raw_files: Mapping[str, bytes]) -> ParsedSkillPackage:
    """校验完整文件包结构、UTF-8 编码、SKILL.md frontmatter 并生成规范化包与清单。"""
    if not raw_files:
        raise ValueError("Skill 包不能为空")
    if len(raw_files) > MAX_PACKAGE_FILES:
        raise ValueError("Skill 包最多 128 个文件，总大小最多 32 MiB")

    normalized_files: dict[str, bytes] = {}
    total_bytes = 0
    for raw_path, payload in raw_files.items():
        clean = normalize_package_path(raw_path)
        if clean in normalized_files:
            raise ValueError("包中存在重复文件路径")
        if not isinstance(payload, (bytes, bytearray)):
            raise ValueError("文件内容必须是字节串")
        data = bytes(payload)
        if len(data) > MAX_RESOURCE_BYTES:
            raise ValueError("Skill 单文件最多 10 MiB")
        total_bytes += len(data)
        if total_bytes > MAX_PACKAGE_BYTES:
            raise ValueError("Skill 包最多 128 个文件，总大小最多 32 MiB")
        normalized_files[clean] = data

    _check_path_conflicts(list(normalized_files.keys()))
    if "SKILL.md" not in normalized_files:
        raise ValueError("Skill 包根目录缺少 SKILL.md")

    text_bodies: dict[str, str] = {}
    manifest: list[dict[str, Any]] = []
    has_scripts = False

    for path in sorted(normalized_files):
        data = normalized_files[path]
        suffix = PurePosixPath(path).suffix.lower()
        strict_text = path == "SKILL.md" or suffix == ".md" or is_executable_script_path(path)
        decoded: str | None = None
        if strict_text:
            if len(data) > MAX_TEXT_BYTES or b"\x00" in data:
                raise ValueError(f"文本文件 {path} 最多 {MAX_TEXT_BYTES // (1024 * 1024)} MiB，且不能含空字符")
            try:
                decoded = data.decode("utf-8")
            except UnicodeDecodeError as exc:
                raise ValueError(f"文本文件 {path} 必须使用 UTF-8 编码") from exc
            text_flag = True
            media_type = TEXT_MEDIA_TYPES.get(suffix, "text/plain")
        elif (suffix in TEXT_SUFFIXES or (not suffix and suffix not in ASSET_MEDIA_TYPES)) and len(data) <= MAX_TEXT_BYTES and b"\x00" not in data:
            try:
                decoded = data.decode("utf-8")
            except UnicodeDecodeError:
                decoded = None
            if decoded is not None:
                text_flag = True
                media_type = TEXT_MEDIA_TYPES.get(suffix, "text/plain")
            else:
                text_flag = False
                media_type = _guess_asset_media_type(path)
        else:
            text_flag = False
            media_type = _guess_asset_media_type(path)

        entry: dict[str, Any] = {
            "path": path,
            "bytes": len(data),
            "sha256": hashlib.sha256(data).hexdigest(),
            "is_text": text_flag,
            "kind": classify_file_kind(path, is_text=text_flag).value,
            "media_type": media_type,
        }
        if decoded is not None:
            text_bodies[path] = decoded
            entry["lines"] = len(decoded.splitlines())
        if is_executable_script_path(path):
            has_scripts = True
        manifest.append(entry)

    frontmatter = parse_skill_frontmatter(text_bodies["SKILL.md"])

    warnings: list[str] = []
    for path, text in text_bodies.items():
        if not path.endswith(".md"):
            continue
        for ref in _MD_LINK_RE.findall(text):
            if ":" in ref or ref.startswith("#"):
                continue
            target_part = ref.split("#", 1)[0].strip()
            if not target_part:
                continue
            candidate = str(PurePosixPath(path).parent / target_part)
            if candidate not in normalized_files:
                warnings.append(f"{path}: 引用文件 {ref} 不在包内")

    content_hash = compute_package_digest(manifest)
    canonical_zip = pack_package_zip(normalized_files, root_prefix=f"{frontmatter.name}/")
    return ParsedSkillPackage(
        frontmatter=frontmatter,
        files=normalized_files,
        manifest=manifest,
        content_hash=content_hash,
        canonical_zip=canonical_zip,
        has_scripts=has_scripts,
        file_count=len(normalized_files),
        total_bytes=total_bytes,
        warnings=tuple(warnings),
    )


def parse_skill_zip(raw_zip: bytes) -> ParsedSkillPackage:
    """一步完成安全解包与完整结构校验。"""
    return inspect_package_files(unpack_package_zip(raw_zip))


def package_cache_dir(content_hash: str, *, storage_dir: str = ".run-private/tool-sandbox") -> Path:
    """解析按包摘要隔离的内容寻址本地只读缓存目录。"""
    if re.fullmatch(r"[a-f0-9]{64}", content_hash or "") is None:
        raise ValueError("Skill 包摘要无效")
    return resolve_sandbox_root(storage_dir) / SKILL_PACKAGE_CACHE_SUBDIR / content_hash


def _remove_readonly_tree(path: Path) -> None:
    def _make_writable(func, target_path, _exc) -> None:
        parent = Path(target_path).parent
        if parent.exists():
            os.chmod(parent, 0o700)
        if Path(target_path).exists():
            os.chmod(target_path, 0o700 if Path(target_path).is_dir() else 0o600)
        func(target_path)

    shutil.rmtree(path, onexc=_make_writable)


def has_cached_package(target: Path, content_hash: str, *, expected_paths: Sequence[str] = ("SKILL.md",)) -> bool:
    """检查本地只读包缓存目录完整性并刷新访问时间戳（原子 rename 保证目录不会半写）。"""
    if target.name != content_hash or target.is_symlink() or not target.is_dir():
        return False
    for rel in expected_paths:
        entry = target / normalize_package_path(rel)
        if entry.is_symlink() or not entry.is_file():
            return False
    try:
        os.utime(target, None)
    except OSError:
        pass
    return True


def materialize_package_cache(
    content_hash: str,
    canonical_zip: bytes,
    *,
    storage_dir: str = ".run-private/tool-sandbox",
) -> Path:
    """无锁原子物化不可变只读包缓存目录；并发竞争时安全复用胜出目录。"""
    target = package_cache_dir(content_hash, storage_dir=storage_dir)
    if has_cached_package(target, content_hash):
        return target
    files = unpack_package_zip(canonical_zip)
    packages_root = target.parent
    packages_root.mkdir(parents=True, exist_ok=True, mode=0o700)
    staging = packages_root / f".tmp-{uuid4().hex}"
    staging.mkdir(mode=0o755)
    try:
        for rel_path, raw in files.items():
            dest = staging / normalize_package_path(rel_path)
            dest.parent.mkdir(parents=True, exist_ok=True, mode=0o755)
            dest.write_bytes(raw)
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
            _remove_readonly_tree(staging)


def read_cached_file_bytes(package_dir: Path, rel_path: str) -> bytes:
    """从已校验的本地只读缓存目录读取单文件字节，拒绝符号链接。"""
    clean = normalize_package_path(rel_path)
    target = package_dir / clean
    if target.is_symlink() or not target.is_file():
        raise FileNotFoundError(f"文件不存在：{clean}")
    return target.read_bytes()
