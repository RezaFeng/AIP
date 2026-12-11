from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
from typing import Any, Literal


DEFAULT_NOISE_DIRS = frozenset(
    {".git", "__pycache__", ".pytest_cache", ".mypy_cache", ".ruff_cache", "node_modules"}
)
BINARY_MAGIC_PREFIXES = (
    b"PK\x03\x04",
    b"PK\x05\x06",
    b"%PDF-",
    b"\x89PNG\r\n\x1a\n",
    b"\xff\xd8\xff",
    b"GIF87a",
    b"GIF89a",
)
MAX_GREP_TEXT_FILE_BYTES = 2 * 1024 * 1024
MAX_GREP_PATTERN_CHARS = 512
MAX_GREP_RESULTS_LIMIT = 200
DEFAULT_GREP_RESULTS = 50
MAX_GREP_CONTEXT_LINES = 5
MAX_GREP_LINE_PREVIEW_CHARS = 300
MAX_GREP_TOTAL_CHARS = 24000
MAX_BRACE_EXPANSIONS = 32
VALID_GREP_OUTPUT_MODES = frozenset({"content", "files_with_matches", "count"})
VALID_GREP_ROOTS = frozenset({"workspace", "input", "skills"})


@dataclass(frozen=True, slots=True)
class WorkspaceGrepQuery:
    pattern: str
    path: str = ""
    include: str = ""
    fixed_strings: bool = False
    case_sensitive: bool = True
    context_lines: int = 0
    output_mode: str = "content"
    max_results: int = DEFAULT_GREP_RESULTS
    root: Literal["workspace", "input", "skills"] = "workspace"

    def to_dict(self) -> dict[str, Any]:
        return {
            "pattern": self.pattern,
            "path": self.path,
            "include": self.include,
            "fixed_strings": self.fixed_strings,
            "case_sensitive": self.case_sensitive,
            "context_lines": self.context_lines,
            "output_mode": self.output_mode,
            "max_results": self.max_results,
            "root": self.root,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "WorkspaceGrepQuery":
        raw_root = str(raw.get("root", "workspace"))
        if raw_root not in VALID_GREP_ROOTS:
            raise ValueError("root 必须为 workspace、input 或 skills")
        root_val: Literal["workspace", "input", "skills"] = (
            "input" if raw_root == "input" else "skills" if raw_root == "skills" else "workspace"
        )
        raw_ctx = raw.get("context_lines", 0)
        if type(raw_ctx) is not int:
            raise ValueError(f"context_lines 须为 0 至 {MAX_GREP_CONTEXT_LINES} 的整数")
        raw_max = raw.get("max_results", DEFAULT_GREP_RESULTS)
        if type(raw_max) is not int:
            raise ValueError(f"max_results 须为 1 至 {MAX_GREP_RESULTS_LIMIT} 的整数")
        return cls(
            pattern=str(raw.get("pattern", "")),
            path=str(raw.get("path", "")),
            include=str(raw.get("include", "")),
            fixed_strings=bool(raw.get("fixed_strings", False)),
            case_sensitive=bool(raw.get("case_sensitive", True)),
            context_lines=raw_ctx,
            output_mode=str(raw.get("output_mode", "content")),
            max_results=raw_max,
            root=root_val,
        )


def normalize_workspace_relpath(raw_path: str, *, allow_root: bool = False, strip_prefix: bool = True) -> str:
    if not isinstance(raw_path, str):
        raise ValueError("path 必须为相对路径字符串")
    normalized = raw_path.strip()
    root_tokens = {"", ".", "/workspace", "/workspace/"} if strip_prefix else {"", "."}
    if normalized in root_tokens:
        if allow_root:
            return ""
        raise ValueError("path 不能为空，且不能指向工作区根目录")
    if strip_prefix and normalized.startswith("/workspace/"):
        normalized = normalized[len("/workspace/") :]
    if (
        not normalized
        or normalized.startswith("/")
        or normalized.startswith("\\")
        or "\\" in normalized
        or "\x00" in normalized
    ):
        raise ValueError("path 必须是合法的 /workspace 内相对路径")
    parts = [part for part in normalized.split("/") if part != ""]
    if not parts or any(part in {".", ".."} for part in parts):
        raise ValueError("path 不允许包含 . 或 .. 路径段")
    if any(part.startswith(".yp-") for part in parts):
        raise ValueError("path 不允许访问系统内部元数据文件")
    return "/".join(parts)


def normalize_input_relpath(raw_path: str, *, allow_root: bool = False, strip_prefix: bool = True) -> str:
    if not isinstance(raw_path, str):
        raise ValueError("path 必须为字符串")
    normalized = raw_path.strip()
    root_tokens = {"", ".", "/input", "/input/"} if strip_prefix else {"", "."}
    if normalized in root_tokens:
        if allow_root:
            return ""
        raise ValueError("path 不能为空，且不能指向 /input 根目录")
    if strip_prefix and normalized.startswith("/input/"):
        normalized = normalized[len("/input/") :]
    if (
        not normalized
        or "/" in normalized
        or "\\" in normalized
        or "\x00" in normalized
        or normalized in {".", ".."}
        or normalized.startswith(".")
    ):
        raise ValueError("path 必须是合法的 /input 单级文件名")
    return normalized


def normalize_skill_relpath(raw_path: str, *, allow_root: bool = False, strip_prefix: bool = True) -> str:
    if not isinstance(raw_path, str):
        raise ValueError("path 必须为字符串")
    normalized = raw_path.strip()
    root_tokens = {"", ".", "/skills", "/skills/"} if strip_prefix else {"", "."}
    if normalized in root_tokens:
        if allow_root:
            return ""
        raise ValueError("path 不能为空，且不能指向 /skills 根目录")
    if strip_prefix and normalized.startswith("/skills/"):
        normalized = normalized[len("/skills/") :]
    if (
        not normalized
        or normalized.startswith("/")
        or normalized.startswith("\\")
        or "\\" in normalized
        or "\x00" in normalized
    ):
        raise ValueError("path 必须是合法的 /skills 内相对路径")
    parts = [part for part in normalized.split("/") if part != ""]
    if not parts or any(part in {".", ".."} or part.startswith(".") for part in parts):
        raise ValueError("path 不允许包含 .、.. 或隐藏路径段")
    return "/".join(parts)


def is_binary_bytes(data: bytes) -> bool:
    if not data:
        return False
    head = data[:8192]
    if b"\x00" in head:
        return True
    return any(head.startswith(prefix) for prefix in BINARY_MAGIC_PREFIXES)


def is_noise_relpath(rel_path: str, *, explicit_base: str = "") -> bool:
    parts = rel_path.split("/")
    if any(part.startswith(".yp-") for part in parts):
        return True
    base_parts = explicit_base.split("/") if explicit_base else []
    check_parts = parts[len(base_parts) :] if base_parts and parts[: len(base_parts)] == base_parts else parts
    return any(part in DEFAULT_NOISE_DIRS for part in check_parts[:-1])


def _expand_braces(pattern: str) -> list[str]:
    results = [pattern]
    while True:
        next_results: list[str] = []
        expanded_any = False
        for item in results:
            open_idx = item.find("{")
            if open_idx == -1:
                next_results.append(item)
                continue
            depth = 0
            close_idx = -1
            for idx in range(open_idx, len(item)):
                ch = item[idx]
                if ch == "{":
                    depth += 1
                elif ch == "}":
                    depth -= 1
                    if depth == 0:
                        close_idx = idx
                        break
            if close_idx == -1:
                next_results.append(item)
                continue
            inner = item[open_idx + 1 : close_idx]
            alternatives: list[str] = []
            buf: list[str] = []
            sub_depth = 0
            for ch in inner:
                if ch == "{":
                    sub_depth += 1
                    buf.append(ch)
                elif ch == "}":
                    sub_depth -= 1
                    buf.append(ch)
                elif ch == "," and sub_depth == 0:
                    alternatives.append("".join(buf))
                    buf = []
                else:
                    buf.append(ch)
            alternatives.append("".join(buf))
            if len(alternatives) <= 1:
                next_results.append(item)
                continue
            expanded_any = True
            prefix = item[:open_idx]
            suffix = item[close_idx + 1 :]
            for alt in alternatives:
                next_results.append(f"{prefix}{alt}{suffix}")
                if len(next_results) > MAX_BRACE_EXPANSIONS:
                    raise ValueError("通配符大括号展开分支过多")
        results = next_results
        if not expanded_any:
            return results


def _glob_fragment_to_regex(fragment: str) -> str:
    out: list[str] = []
    idx = 0
    length = len(fragment)
    while idx < length:
        ch = fragment[idx]
        if ch == "*":
            if idx + 1 < length and fragment[idx + 1] == "*":
                if idx + 2 < length and fragment[idx + 2] == "/":
                    out.append("(?:.*/)?")
                    idx += 3
                else:
                    out.append(".*")
                    idx += 2
            else:
                out.append("[^/]*")
                idx += 1
        elif ch == "?":
            out.append("[^/]")
            idx += 1
        elif ch == "[":
            end = idx + 1
            if end < length and fragment[end] in {"!", "^"}:
                end += 1
            if end < length and fragment[end] == "]":
                end += 1
            while end < length and fragment[end] != "]":
                end += 1
            if end >= length:
                out.append(re.escape(ch))
                idx += 1
            else:
                inner = fragment[idx + 1 : end]
                if inner.startswith("!"):
                    inner = "^" + inner[1:]
                out.append(f"[{inner}]")
                idx = end + 1
        else:
            out.append(re.escape(ch))
            idx += 1
    return "".join(out)


def compile_workspace_glob(pattern: str) -> re.Pattern[str]:
    if not isinstance(pattern, str) or not pattern.strip():
        raise ValueError("pattern 不能为空")
    cleaned = pattern.strip().replace("\\", "/")
    while cleaned.startswith("./"):
        cleaned = cleaned[2:]
    if cleaned.startswith("/workspace/"):
        cleaned = cleaned[len("/workspace/") :]
    elif cleaned.startswith("/input/"):
        cleaned = cleaned[len("/input/") :]
    elif cleaned.startswith("/skills/"):
        cleaned = cleaned[len("/skills/") :]
    cleaned = cleaned.lstrip("/")
    if not cleaned:
        raise ValueError("pattern 不能为空")
    branches = _expand_braces(cleaned)
    regex_parts: list[str] = []
    for branch in branches:
        body = _glob_fragment_to_regex(branch)
        if "/" in branch:
            regex_parts.append(f"^{body}$")
        else:
            regex_parts.append(f"^(?:.*/)?{body}$")
    try:
        return re.compile("|".join(regex_parts))
    except re.error as exc:
        raise ValueError(f"无效的通配符模式：{exc}") from None


def _grep_bytes_items(
    items: Iterable[tuple[str, int, int, bytes | Callable[[], bytes]]],
    query: WorkspaceGrepQuery,
    *,
    base_exists: bool,
) -> dict[str, Any]:
    if query.root not in VALID_GREP_ROOTS:
        raise ValueError("root 必须为 workspace、input 或 skills")
    if not isinstance(query.pattern, str) or not query.pattern:
        raise ValueError("pattern 不能为空")
    if len(query.pattern) > MAX_GREP_PATTERN_CHARS:
        raise ValueError(f"pattern 长度不能超过 {MAX_GREP_PATTERN_CHARS} 字符")
    if query.output_mode not in VALID_GREP_OUTPUT_MODES:
        raise ValueError("output_mode 必须为 content、files_with_matches 或 count")
    if type(query.context_lines) is not int or not 0 <= query.context_lines <= MAX_GREP_CONTEXT_LINES:
        raise ValueError(f"context_lines 须为 0 至 {MAX_GREP_CONTEXT_LINES} 的整数")
    if type(query.max_results) is not int or not 1 <= query.max_results <= MAX_GREP_RESULTS_LIMIT:
        raise ValueError(f"max_results 须为 1 至 {MAX_GREP_RESULTS_LIMIT} 的整数")

    flags = 0 if query.case_sensitive else re.IGNORECASE
    raw_pattern = re.escape(query.pattern) if query.fixed_strings else query.pattern
    try:
        matcher = re.compile(raw_pattern, flags)
    except re.error as exc:
        raise ValueError(f"无效的正则表达式：{exc}") from None

    is_input = query.root == "input"
    is_skills = query.root == "skills"
    root_prefix = "/input" if is_input else "/skills" if is_skills else "/workspace"
    base = (
        normalize_input_relpath(query.path, allow_root=True)
        if is_input
        else normalize_skill_relpath(query.path, allow_root=True)
        if is_skills
        else normalize_workspace_relpath(query.path, allow_root=True)
    )
    include_re = compile_workspace_glob(query.include) if query.include.strip() else None

    candidates: list[tuple[str, int, int, bytes | Callable[[], bytes]]] = []
    matched_base = False
    for rel, byte_size, mtime_ns, payload in items:
        if base:
            if rel == base:
                matched_base = True
            elif not is_input and rel.startswith(f"{base}/"):
                matched_base = True
            else:
                continue
        if not is_input and is_noise_relpath(rel, explicit_base=base):
            continue
        if byte_size > MAX_GREP_TEXT_FILE_BYTES:
            continue
        if include_re is not None:
            rel_for_glob = rel[len(base) + 1 :] if (base and not is_input and rel.startswith(f"{base}/")) else rel
            if not (include_re.match(rel) or include_re.match(rel_for_glob)):
                continue
        candidates.append((rel, byte_size, mtime_ns, payload))

    if base and not matched_base and not base_exists:
        if is_input:
            raise FileNotFoundError(f"输入文件不存在：/input/{base}")
        if is_skills:
            raise FileNotFoundError(f"技能路径不存在：/skills/{base}")
        raise FileNotFoundError(f"工作区路径不存在：{base}")

    candidates.sort(key=lambda item: (-item[2], item[0]))

    matched_files = 0
    total_matches = 0
    truncated = False
    file_entries: list[dict[str, Any]] = []
    count_entries: list[dict[str, Any]] = []
    content_entries: list[dict[str, Any]] = []
    returned_matches = 0
    total_chars = 0

    for rel, _, _, payload in candidates:
        raw = payload() if callable(payload) else payload
        if len(raw) > MAX_GREP_TEXT_FILE_BYTES or is_binary_bytes(raw):
            continue
        text = raw.decode("utf-8", errors="replace")
        lines = text.splitlines()
        hit_indices = [idx for idx, line in enumerate(lines) if matcher.search(line) is not None]
        if not hit_indices:
            continue

        matched_files += 1
        total_matches += len(hit_indices)
        workspace_path = f"{root_prefix}/{rel}"
        display_path = workspace_path if (is_input or is_skills) else rel

        if query.output_mode == "files_with_matches":
            if len(file_entries) < query.max_results:
                file_entries.append({"path": display_path, "workspace_path": workspace_path})
            else:
                truncated = True
            continue

        if query.output_mode == "count":
            if len(count_entries) < query.max_results:
                count_entries.append({"path": display_path, "workspace_path": workspace_path, "count": len(hit_indices)})
            else:
                truncated = True
            continue

        if truncated:
            continue

        hit_set = set(hit_indices)
        selected_hits: list[int] = []
        for idx in hit_indices:
            if returned_matches >= query.max_results:
                truncated = True
                break
            selected_hits.append(idx)
            returned_matches += 1
        if not selected_hits:
            continue

        windows: list[tuple[int, int]] = []
        line_count = len(lines)
        for idx in selected_hits:
            start = max(0, idx - query.context_lines)
            end = min(line_count - 1, idx + query.context_lines)
            if windows and start <= windows[-1][1] + 1:
                windows[-1] = (windows[-1][0], max(windows[-1][1], end))
            else:
                windows.append((start, end))

        formatted_lines: list[str] = []
        for w_idx, (start, end) in enumerate(windows):
            if w_idx > 0 and query.context_lines > 0:
                formatted_lines.append("--")
            for line_idx in range(start, end + 1):
                line_text = lines[line_idx]
                if len(line_text) > MAX_GREP_LINE_PREVIEW_CHARS:
                    line_text = line_text[:MAX_GREP_LINE_PREVIEW_CHARS] + "..."
                sep = ":" if line_idx in hit_set else "-"
                entry_str = f"{line_idx + 1}{sep}{line_text}"
                if total_chars + len(entry_str) > MAX_GREP_TOTAL_CHARS:
                    truncated = True
                    break
                formatted_lines.append(entry_str)
                total_chars += len(entry_str) + 2
            if truncated:
                break

        if formatted_lines:
            content_entries.append(
                {
                    "path": display_path,
                    "workspace_path": workspace_path,
                    "lines": formatted_lines,
                }
            )

    result: dict[str, Any] = {
        "mode": query.output_mode,
        "pattern": query.pattern,
        "path": f"{root_prefix}/{base}" if base else root_prefix,
        "matched_files": matched_files,
        "total_matches": total_matches,
        "truncated": truncated,
    }
    if query.output_mode == "files_with_matches":
        result["files"] = file_entries
    elif query.output_mode == "count":
        result["counts"] = count_entries
    else:
        result["matches"] = content_entries
    return result


def _try_rg_candidate_files(
    resolved_root: Path,
    search_target: Path,
    query: WorkspaceGrepQuery,
    *,
    is_input: bool,
    explicit_base: str = "",
) -> list[tuple[str, int, int, Callable[[], bytes]]] | None:
    rg_bin = shutil.which("rg")
    if not rg_bin:
        return None
    cmd = [
        rg_bin,
        "--files-with-matches",
        "--null",
        "--hidden",
        "--no-ignore",
        "--no-messages",
        f"--max-filesize={MAX_GREP_TEXT_FILE_BYTES}",
        "--glob",
        "!.yp-*",
        "--glob",
        "!.yp-*/**",
    ]
    if is_input:
        cmd.extend(["--max-depth", "1"])
    else:
        base_parts = set(explicit_base.split("/")) if explicit_base else set()
        for noise_dir in sorted(DEFAULT_NOISE_DIRS):
            if noise_dir not in base_parts:
                cmd.extend(["--glob", f"!{noise_dir}/**"])
    if query.fixed_strings:
        cmd.append("-F")
    if not query.case_sensitive:
        cmd.append("-i")
    cmd.extend(["-e", query.pattern, "--", str(search_target)])
    try:
        proc = subprocess.run(cmd, capture_output=True, timeout=15, check=False)
    except (OSError, subprocess.SubprocessError):
        return None
    if proc.returncode == 1:
        return []
    if proc.returncode != 0:
        return None
    collected: list[tuple[str, int, int, Callable[[], bytes]]] = []
    for raw_path in proc.stdout.split(b"\x00"):
        if not raw_path:
            continue
        full = Path(os.fsdecode(raw_path))
        try:
            rel_path = full.relative_to(resolved_root)
        except ValueError:
            continue
        parts = rel_path.parts
        if not parts:
            continue
        if is_input and (len(parts) != 1 or parts[0].startswith(".")):
            continue
        if any(part.startswith(".yp-") for part in parts):
            continue
        cur = resolved_root
        has_symlink = False
        for part in parts:
            cur = cur / part
            if cur.is_symlink():
                has_symlink = True
                break
        if has_symlink:
            continue
        try:
            st = cur.lstat()
        except FileNotFoundError:
            continue
        if not stat.S_ISREG(st.st_mode):
            continue
        collected.append((rel_path.as_posix(), int(st.st_size), int(st.st_mtime_ns), cur.read_bytes))
    return collected


def grep_directory(root_dir: Path, query: WorkspaceGrepQuery) -> dict[str, Any]:
    if query.root not in VALID_GREP_ROOTS:
        raise ValueError("root 必须为 workspace、input 或 skills")
    if not isinstance(query.pattern, str) or not query.pattern:
        raise ValueError("pattern 不能为空")
    if len(query.pattern) > MAX_GREP_PATTERN_CHARS:
        raise ValueError(f"pattern 长度不能超过 {MAX_GREP_PATTERN_CHARS} 字符")
    flags = 0 if query.case_sensitive else re.IGNORECASE
    raw_pattern = re.escape(query.pattern) if query.fixed_strings else query.pattern
    try:
        re.compile(raw_pattern, flags)
    except re.error as exc:
        raise ValueError(f"无效的正则表达式：{exc}") from None
    is_input = query.root == "input"
    is_skills = query.root == "skills"
    base = (
        normalize_input_relpath(query.path, allow_root=True)
        if is_input
        else normalize_skill_relpath(query.path, allow_root=True)
        if is_skills
        else normalize_workspace_relpath(query.path, allow_root=True)
    )
    resolved_root = root_dir.resolve()
    base_exists = True
    search_target = resolved_root
    if base:
        target = resolved_root
        for part in base.split("/"):
            candidate = target / part
            if candidate.is_symlink():
                raise ValueError("不允许访问符号链接路径")
            target = candidate
        if not target.exists():
            base_exists = False
        else:
            search_target = target

    if not base_exists or not resolved_root.is_dir():
        return _grep_bytes_items([], query, base_exists=base_exists)

    if search_target.is_file():
        try:
            st = search_target.lstat()
        except FileNotFoundError:
            return _grep_bytes_items([], query, base_exists=False)
        if stat.S_ISREG(st.st_mode):
            rel = search_target.relative_to(resolved_root).as_posix()
            return _grep_bytes_items(
                [(rel, int(st.st_size), int(st.st_mtime_ns), search_target.read_bytes)],
                query,
                base_exists=True,
            )
        return _grep_bytes_items([], query, base_exists=True)

    rg_candidates = _try_rg_candidate_files(
        resolved_root,
        search_target,
        query,
        is_input=is_input,
        explicit_base=base,
    )
    if rg_candidates is not None:
        return _grep_bytes_items(rg_candidates, query, base_exists=base_exists)

    collected: list[tuple[str, int, int, Callable[[], bytes]]] = []
    if is_input:
        for entry in sorted(resolved_root.iterdir(), key=lambda p: p.name):
            if entry.name.startswith(".") or entry.is_symlink():
                continue
            try:
                st = entry.lstat()
            except FileNotFoundError:
                continue
            if not stat.S_ISREG(st.st_mode):
                continue
            collected.append((entry.name, int(st.st_size), int(st.st_mtime_ns), entry.read_bytes))
    else:
        for dirpath, dirnames, filenames in os.walk(search_target, followlinks=False):
            dirnames[:] = [
                name
                for name in sorted(dirnames)
                if not name.startswith(".yp-") and not (Path(dirpath) / name).is_symlink()
            ]
            for fname in sorted(filenames):
                if fname.startswith(".yp-"):
                    continue
                full = Path(dirpath) / fname
                if full.is_symlink():
                    continue
                try:
                    st = full.lstat()
                except FileNotFoundError:
                    continue
                if not stat.S_ISREG(st.st_mode):
                    continue
                rel = full.relative_to(resolved_root).as_posix()
                collected.append((rel, int(st.st_size), int(st.st_mtime_ns), full.read_bytes))
    return _grep_bytes_items(collected, query, base_exists=base_exists)


def grep_bytes_map(
    files: Mapping[str, bytes],
    query: WorkspaceGrepQuery,
    *,
    mtimes_ns: Mapping[str, int] | None = None,
) -> dict[str, Any]:
    mtimes = mtimes_ns or {}
    collected = [
        (rel, len(raw), int(mtimes.get(rel, 0)), raw)
        for rel, raw in sorted(files.items())
    ]
    return _grep_bytes_items(collected, query, base_exists=False)
