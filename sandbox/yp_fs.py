#!/usr/bin/env python3
"""沙箱内轻量级安全文件系统与检索辅助脚本（纯标准库，预装于 /opt/code-sandbox/yp_fs.py）。"""

from __future__ import annotations

import json
import os
from pathlib import Path
import posixpath
import stat
import sys
import tarfile
from typing import Any

from grep_kernel import WorkspaceGrepQuery, grep_directory


def _emit(payload: dict[str, Any]) -> None:
    sys.stdout.write(json.dumps(payload, ensure_ascii=False))
    sys.stdout.flush()


def _fail(message: str, error_type: str = "ValueError") -> None:
    _emit({"ok": False, "error_type": error_type, "message": message})
    raise SystemExit(0)


def _root_for(name: str) -> str:
    if name in {"workspace", "/workspace"}:
        return os.environ.get("YP_WORKSPACE_ROOT", "/workspace")
    if name in {"input", "/input"}:
        return os.environ.get("YP_INPUT_ROOT", "/input")
    if name in {"skills", "/skills"}:
        return os.environ.get("YP_SKILLS_ROOT", "/skills")
    _fail("非法根目录")
    raise AssertionError("unreachable")


def _safe_join(base: str, rel_path: str, *, is_workspace: bool = False) -> str:
    clean = rel_path.strip().lstrip("/")
    if not clean or "\\" in clean or "\x00" in clean:
        _fail("路径不合法")
    parts = [part for part in clean.split("/") if part]
    if not parts or any(part in {".", ".."} for part in parts):
        _fail("路径不允许包含 . 或 ..")
    if is_workspace and any(part.startswith(".yp-") for part in parts):
        _fail("不允许访问系统内部元数据文件")
    cur = base
    for part in parts:
        cur = os.path.join(cur, part)
        if os.path.islink(cur):
            _fail("不允许访问或操作符号链接路径")
    resolved_base = os.path.realpath(base)
    resolved_cur = os.path.realpath(cur)
    if resolved_cur == resolved_base or not resolved_cur.startswith(resolved_base + os.sep):
        _fail(f"目标路径超出 {base} 允许边界")
    return cur


def _scan_workspace(base: str) -> tuple[int, int]:
    count = 0
    total = 0
    for dirpath, dirnames, filenames in os.walk(base, followlinks=False):
        dirnames[:] = [
            d for d in sorted(dirnames) if not d.startswith(".yp-") and not os.path.islink(os.path.join(dirpath, d))
        ]
        for fname in sorted(filenames):
            if fname.startswith(".yp-"):
                continue
            full = os.path.join(dirpath, fname)
            if os.path.islink(full):
                continue
            try:
                st = os.lstat(full)
            except FileNotFoundError:
                continue
            if stat.S_ISREG(st.st_mode):
                count += 1
                total += int(st.st_size)
    return count, total


def _cmd_check_read(args: list[str]) -> None:
    if len(args) != 2:
        _fail("check_read 参数数量无效")
    root_name, rel_path = args
    root_dir = _root_for(root_name)
    is_ws = root_name in {"workspace", "/workspace"}
    target = _safe_join(root_dir, rel_path, is_workspace=is_ws)
    if not os.path.exists(target):
        label = "工作区文件" if is_ws else "输入文件" if root_name in {"input", "/input"} else "技能文件"
        _fail(f"{label}不存在：{rel_path}", error_type="FileNotFoundError")
    st = os.lstat(target)
    if not stat.S_ISREG(st.st_mode):
        _fail(f"目标不是常规文件：{rel_path}")
    _emit({"ok": True, "byte_size": int(st.st_size)})


def _cmd_write(args: list[str]) -> None:
    if len(args) != 5:
        _fail("write 参数数量无效")
    rel_path, stage_path, append_flag, max_files_raw, max_bytes_raw = args
    append = append_flag == "1"
    max_files = int(max_files_raw)
    max_bytes = int(max_bytes_raw)
    if not os.path.isfile(stage_path) or os.path.islink(stage_path):
        _fail("临时写入文件无效")
    ws_root = _root_for("workspace")
    target = _safe_join(ws_root, rel_path, is_workspace=True)
    if os.path.isdir(target):
        _fail(f"目标路径已存在同名目录：{rel_path}")
    exists = os.path.exists(target)
    existing_size = 0
    if exists:
        st = os.lstat(target)
        if not stat.S_ISREG(st.st_mode):
            _fail(f"目标不是常规文件：{rel_path}")
        existing_size = int(st.st_size)
    stage_size = int(os.lstat(stage_path).st_size)
    new_size = (existing_size + stage_size) if append else stage_size
    file_count, total_bytes = _scan_workspace(ws_root)
    adding = 0 if exists else 1
    if file_count + adding > max_files or total_bytes - existing_size + new_size > max_bytes:
        _fail("工作区文件数量或容量超过上限")
    parent_dir = os.path.dirname(target)
    os.makedirs(parent_dir, exist_ok=True)
    if append:
        with open(stage_path, "rb") as src, open(target, "ab") as dst:
            while chunk := src.read(65536):
                dst.write(chunk)
        os.chmod(target, 0o644)
    else:
        tmp_dst = os.path.join(parent_dir, f".yp-tmp-{os.getpid()}")
        try:
            with open(stage_path, "rb") as src, open(tmp_dst, "wb") as dst:
                while chunk := src.read(65536):
                    dst.write(chunk)
            os.chmod(tmp_dst, 0o644)
            os.replace(tmp_dst, target)
        finally:
            if os.path.exists(tmp_dst):
                os.unlink(tmp_dst)
    _emit({"ok": True, "byte_size": int(os.lstat(target).st_size)})


def _cmd_delete(args: list[str]) -> None:
    if len(args) != 1:
        _fail("delete 参数数量无效")
    rel_path = args[0]
    target = _safe_join(_root_for("workspace"), rel_path, is_workspace=True)
    if os.path.isdir(target):
        _fail(f"不允许删除目录：{rel_path}")
    if not os.path.exists(target):
        _fail(f"工作区文件不存在：{rel_path}", error_type="FileNotFoundError")
    if not stat.S_ISREG(os.lstat(target).st_mode):
        _fail(f"目标不是常规文件：{rel_path}")
    os.unlink(target)
    _emit({"ok": True})


def _cmd_move(args: list[str]) -> None:
    if len(args) != 3:
        _fail("move 参数数量无效")
    src_rel, dst_rel, overwrite_flag = args
    overwrite = overwrite_flag == "1"
    ws_root = _root_for("workspace")
    src = _safe_join(ws_root, src_rel, is_workspace=True)
    dst = _safe_join(ws_root, dst_rel, is_workspace=True)
    if os.path.isdir(src):
        _fail(f"不允许移动目录：{src_rel}")
    if not os.path.exists(src):
        _fail(f"工作区源文件不存在：{src_rel}", error_type="FileNotFoundError")
    if not stat.S_ISREG(os.lstat(src).st_mode):
        _fail(f"源路径不是常规文件：{src_rel}")
    if os.path.isdir(dst):
        _fail(f"目标路径已存在同名目录：{dst_rel}")
    if os.path.exists(dst) and not overwrite:
        _fail(f"目标文件已存在：{dst_rel}")
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    os.replace(src, dst)
    os.chmod(dst, 0o644)
    _emit({"ok": True, "byte_size": int(os.lstat(dst).st_size)})


def _cmd_export_tar(args: list[str]) -> None:
    if len(args) != 3:
        _fail("export_tar 参数数量无效")
    out_path, max_files_raw, max_bytes_raw = args
    max_files = int(max_files_raw)
    max_bytes = int(max_bytes_raw)
    base = _root_for("workspace")
    count = 0
    total = 0
    with tarfile.open(out_path, "w:gz") as tf:
        for dirpath, dirnames, filenames in os.walk(base, followlinks=False):
            dirnames[:] = [
                d for d in sorted(dirnames) if not d.startswith(".yp-") and not os.path.islink(os.path.join(dirpath, d))
            ]
            for fname in sorted(filenames):
                if fname.startswith(".yp-"):
                    continue
                full = os.path.join(dirpath, fname)
                if os.path.islink(full):
                    continue
                st = os.lstat(full)
                if not stat.S_ISREG(st.st_mode):
                    continue
                count += 1
                total += int(st.st_size)
                if count > max_files or total > max_bytes:
                    _fail("导出工作区快照超出文件数量或容量上限")
                tf.add(full, arcname=os.path.relpath(full, base).replace(os.sep, "/"))
    _emit({"ok": True, "file_count": count, "total_bytes": total})


def _cmd_import_tar(args: list[str]) -> None:
    if len(args) != 3:
        _fail("import_tar 参数数量无效")
    in_path, max_files_raw, max_bytes_raw = args
    max_files = int(max_files_raw)
    max_bytes = int(max_bytes_raw)
    ws_root = _root_for("workspace")
    count = 0
    total = 0
    with tarfile.open(in_path, "r:gz") as tf:
        for member in tf.getmembers():
            if member.isdir():
                continue
            if not member.isfile() or member.issym() or member.islnk():
                _fail(f"快照包含不允许的条目类型：{member.name}")
            rel = posixpath.normpath(member.name.lstrip("./"))
            head = rel.split("/")[0]
            if rel.startswith("/") or rel.startswith("..") or not head or head.startswith(".yp-"):
                _fail(f"快照路径非法：{member.name}")
            if member.size < 0 or member.size > max_bytes:
                _fail(f"快照文件体积非法：{rel}")
            dst = _safe_join(ws_root, rel, is_workspace=True)
            stream = tf.extractfile(member)
            if stream is None:
                continue
            data = stream.read(max_bytes - total + 1)
            count += 1
            total += len(data)
            if count > max_files or total > max_bytes:
                _fail("工作区快照超过安全恢复容量上限")
            os.makedirs(os.path.dirname(dst), exist_ok=True)
            with open(dst, "wb") as out:
                out.write(data)
            os.chmod(dst, 0o644)
    _emit({"ok": True, "file_count": count, "total_bytes": total})


def _cmd_grep() -> None:
    raw_query = json.loads(os.environ["YP_GREP_QUERY"])
    query = WorkspaceGrepQuery.from_dict(raw_query)
    default_root = "/input" if query.root == "input" else "/skills" if query.root == "skills" else "/workspace"
    root_path = Path(os.environ.get("YP_GREP_ROOT", default_root))
    data = grep_directory(root_path, query)
    _emit({"ok": True, "data": data})


def main(argv: list[str]) -> None:
    if len(argv) < 2:
        _fail("缺少子命令")
    subcmd = argv[1]
    rest = argv[2:]
    try:
        if subcmd == "check_read":
            _cmd_check_read(rest)
        elif subcmd == "write":
            _cmd_write(rest)
        elif subcmd == "delete":
            _cmd_delete(rest)
        elif subcmd == "move":
            _cmd_move(rest)
        elif subcmd == "export_tar":
            _cmd_export_tar(rest)
        elif subcmd == "import_tar":
            _cmd_import_tar(rest)
        elif subcmd == "grep":
            _cmd_grep()
        else:
            _fail(f"未知子命令：{subcmd}")
    except FileNotFoundError as exc:
        _fail(str(exc), error_type="FileNotFoundError")
    except ValueError as exc:
        _fail(str(exc), error_type="ValueError")


if __name__ == "__main__":
    main(sys.argv)
