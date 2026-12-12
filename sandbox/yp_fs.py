#!/usr/bin/env python3
"""沙箱内轻量级安全文件系统与检索辅助脚本（纯标准库，预装于 /opt/code-sandbox/yp_fs.py）。"""

from __future__ import annotations

import errno
import json
import os
import stat
import sys
import tarfile
from typing import Any
from uuid import uuid4

_DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW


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
    if not normalized or normalized.startswith("/") or normalized.startswith("\\") or "\\" in normalized or "\x00" in normalized:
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
    if not normalized or "/" in normalized or "\\" in normalized or "\x00" in normalized or normalized in {".", ".."} or normalized.startswith("."):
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
    if not normalized or normalized.startswith("/") or normalized.startswith("\\") or "\\" in normalized or "\x00" in normalized:
        raise ValueError("path 必须是合法的 /skills 内相对路径")
    parts = [part for part in normalized.split("/") if part != ""]
    if not parts or any(part in {".", ".."} or part.startswith(".") for part in parts):
        raise ValueError("path 不允许包含 .、.. 或隐藏路径段")
    return "/".join(parts)


def _emit(payload: dict[str, Any]) -> None:
    encoded = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    out_file = os.environ.get("YP_OUT_FILE", "").strip()
    if out_file:
        fd = os.open(out_file, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
        try:
            os.fchmod(fd, 0o600)
            with os.fdopen(fd, "wb") as stream:
                stream.write(encoded)
                fd = -1
        finally:
            if fd >= 0:
                os.close(fd)
        return
    sys.stdout.buffer.write(encoded)
    sys.stdout.buffer.flush()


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


def _normalize_for_root(root_name: str, rel_path: str) -> tuple[str, str]:
    base = _root_for(root_name)
    if root_name in {"workspace", "/workspace"}:
        clean = normalize_workspace_relpath(rel_path, allow_root=False, strip_prefix=False)
    elif root_name in {"input", "/input"}:
        clean = normalize_input_relpath(rel_path, allow_root=False, strip_prefix=False)
    else:
        clean = normalize_skill_relpath(rel_path, allow_root=False, strip_prefix=False)
    return base, clean


def _open_dir_nofollow(base_dir: str, dir_parts: list[str], *, create: bool = False) -> int:
    try:
        cur_fd = os.open(base_dir, _DIR_FLAGS)
    except OSError as exc:
        if exc.errno in (errno.ELOOP, errno.ENOTDIR):
            _fail("不允许访问或操作符号链接路径")
        raise
    try:
        for part in dir_parts:
            if create:
                try:
                    os.mkdir(part, 0o755, dir_fd=cur_fd)
                except FileExistsError:
                    pass
            try:
                next_fd = os.open(part, _DIR_FLAGS, dir_fd=cur_fd)
            except FileNotFoundError:
                raise
            except OSError as exc:
                if exc.errno in (errno.ELOOP, errno.ENOTDIR):
                    _fail("不允许访问或操作符号链接路径")
                raise
            os.close(cur_fd)
            cur_fd = next_fd
        return cur_fd
    except BaseException:
        os.close(cur_fd)
        raise


def _open_leaf_read_nofollow(root_name: str, rel_path: str) -> tuple[int, os.stat_result]:
    base, clean = _normalize_for_root(root_name, rel_path)
    parts = clean.split("/")
    dir_parts, leaf = parts[:-1], parts[-1]
    is_ws = root_name in {"workspace", "/workspace"}
    label = "工作区文件" if is_ws else "输入文件" if root_name in {"input", "/input"} else "技能文件"
    try:
        parent_fd = _open_dir_nofollow(base, dir_parts, create=False)
    except FileNotFoundError:
        _fail(f"{label}不存在：{rel_path}", error_type="FileNotFoundError")
        raise AssertionError("unreachable")
    try:
        try:
            leaf_fd = os.open(leaf, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=parent_fd)
        except FileNotFoundError:
            _fail(f"{label}不存在：{rel_path}", error_type="FileNotFoundError")
            raise AssertionError("unreachable")
        except OSError as exc:
            if exc.errno == errno.ELOOP:
                _fail("不允许访问或操作符号链接路径")
            if exc.errno == errno.EISDIR:
                _fail(f"目标不是常规文件：{rel_path}")
            raise
    finally:
        os.close(parent_fd)
    try:
        st = os.fstat(leaf_fd)
        if not stat.S_ISREG(st.st_mode):
            _fail(f"目标不是常规文件：{rel_path}")
        return leaf_fd, st
    except BaseException:
        os.close(leaf_fd)
        raise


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
    leaf_fd, st = _open_leaf_read_nofollow(root_name, rel_path)
    os.close(leaf_fd)
    _emit({"ok": True, "byte_size": int(st.st_size)})


def _cmd_copy_read(args: list[str]) -> None:
    if len(args) != 3:
        _fail("copy_read 参数数量无效")
    root_name, rel_path, stage_out_path = args
    leaf_fd, st = _open_leaf_read_nofollow(root_name, rel_path)
    try:
        out_fd = os.open(stage_out_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
        try:
            os.fchmod(out_fd, 0o600)
            with os.fdopen(leaf_fd, "rb") as src, os.fdopen(out_fd, "wb") as dst:
                leaf_fd = -1
                out_fd = -1
                while chunk := src.read(65536):
                    dst.write(chunk)
        finally:
            if out_fd >= 0:
                os.close(out_fd)
    finally:
        if leaf_fd >= 0:
            os.close(leaf_fd)
    _emit({"ok": True, "byte_size": int(st.st_size)})


def _open_stage_read(stage_path: str) -> tuple[int, int]:
    try:
        stage_fd = os.open(stage_path, os.O_RDONLY | os.O_NOFOLLOW)
    except OSError:
        _fail("临时写入文件无效")
        raise AssertionError("unreachable")
    try:
        st = os.fstat(stage_fd)
        if not stat.S_ISREG(st.st_mode):
            _fail("临时写入文件无效")
        return stage_fd, int(st.st_size)
    except BaseException:
        os.close(stage_fd)
        raise


def _cmd_write(args: list[str]) -> None:
    if len(args) != 5:
        _fail("write 参数数量无效")
    rel_path, stage_path, append_flag, max_files_raw, max_bytes_raw = args
    append = append_flag == "1"
    max_files = int(max_files_raw)
    max_bytes = int(max_bytes_raw)
    stage_fd, stage_size = _open_stage_read(stage_path)
    try:
        ws_root, clean = _normalize_for_root("workspace", rel_path)
        parts = clean.split("/")
        dir_parts, leaf = parts[:-1], parts[-1]
        parent_fd = _open_dir_nofollow(ws_root, dir_parts, create=True)
        try:
            exists = False
            existing_size = 0
            try:
                st = os.lstat(leaf, dir_fd=parent_fd)
                if stat.S_ISLNK(st.st_mode):
                    _fail("不允许访问或操作符号链接路径")
                if stat.S_ISDIR(st.st_mode):
                    _fail(f"目标路径已存在同名目录：{rel_path}")
                if not stat.S_ISREG(st.st_mode):
                    _fail(f"目标不是常规文件：{rel_path}")
                exists = True
                existing_size = int(st.st_size)
            except FileNotFoundError:
                pass

            new_size = (existing_size + stage_size) if append else stage_size
            file_count, total_bytes = _scan_workspace(ws_root)
            adding = 0 if exists else 1
            if file_count + adding > max_files or total_bytes - existing_size + new_size > max_bytes:
                _fail("工作区文件数量或容量超过上限")

            if append:
                dst_fd = os.open(leaf, os.O_WRONLY | os.O_CREAT | os.O_APPEND | os.O_NOFOLLOW, 0o644, dir_fd=parent_fd)
                try:
                    with os.fdopen(stage_fd, "rb") as src, os.fdopen(dst_fd, "ab") as dst:
                        stage_fd = -1
                        dst_fd = -1
                        while chunk := src.read(65536):
                            dst.write(chunk)
                        dst.flush()
                        os.fchmod(dst.fileno(), 0o644)
                        final_size = int(os.fstat(dst.fileno()).st_size)
                finally:
                    if dst_fd >= 0:
                        os.close(dst_fd)
            else:
                tmp_name = f".yp-tmp-{uuid4().hex}"
                tmp_fd = os.open(tmp_name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o644, dir_fd=parent_fd)
                try:
                    with os.fdopen(stage_fd, "rb") as src, os.fdopen(tmp_fd, "wb") as dst:
                        stage_fd = -1
                        tmp_fd = -1
                        while chunk := src.read(65536):
                            dst.write(chunk)
                        dst.flush()
                        os.fchmod(dst.fileno(), 0o644)
                        final_size = int(os.fstat(dst.fileno()).st_size)
                    os.replace(tmp_name, leaf, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
                except BaseException:
                    if tmp_fd >= 0:
                        os.close(tmp_fd)
                    try:
                        os.unlink(tmp_name, dir_fd=parent_fd)
                    except OSError:
                        pass
                    raise
            _emit({"ok": True, "byte_size": final_size})
        finally:
            os.close(parent_fd)
    finally:
        if stage_fd >= 0:
            os.close(stage_fd)


def _cmd_write_ro(args: list[str]) -> None:
    if len(args) != 3:
        _fail("write_ro 参数数量无效")
    root_name, rel_path, stage_path = args
    if root_name not in {"input", "/input", "skills", "/skills"}:
        _fail("write_ro 仅允许写入 input 或 skills")
    stage_fd, _ = _open_stage_read(stage_path)
    try:
        base, clean = _normalize_for_root(root_name, rel_path)
        parts = clean.split("/")
        dir_parts, leaf = parts[:-1], parts[-1]
        parent_fd = _open_dir_nofollow(base, dir_parts, create=True)
        try:
            try:
                st = os.lstat(leaf, dir_fd=parent_fd)
                if stat.S_ISLNK(st.st_mode):
                    _fail("不允许访问或操作符号链接路径")
                if stat.S_ISDIR(st.st_mode):
                    _fail(f"目标路径已存在同名目录：{rel_path}")
                os.chmod(leaf, 0o600, dir_fd=parent_fd)
                os.unlink(leaf, dir_fd=parent_fd)
            except FileNotFoundError:
                pass
            tmp_name = f".yp-tmp-{uuid4().hex}"
            tmp_fd = os.open(tmp_name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o444, dir_fd=parent_fd)
            try:
                with os.fdopen(stage_fd, "rb") as src, os.fdopen(tmp_fd, "wb") as dst:
                    stage_fd = -1
                    tmp_fd = -1
                    while chunk := src.read(65536):
                        dst.write(chunk)
                    dst.flush()
                    os.fchmod(dst.fileno(), 0o444)
                    final_size = int(os.fstat(dst.fileno()).st_size)
                os.replace(tmp_name, leaf, src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
            except BaseException:
                if tmp_fd >= 0:
                    os.close(tmp_fd)
                try:
                    os.unlink(tmp_name, dir_fd=parent_fd)
                except OSError:
                    pass
                raise
            _emit({"ok": True, "byte_size": final_size})
        finally:
            os.close(parent_fd)
    finally:
        if stage_fd >= 0:
            os.close(stage_fd)


def _cmd_delete(args: list[str]) -> None:
    if len(args) != 1:
        _fail("delete 参数数量无效")
    rel_path = args[0]
    ws_root, clean = _normalize_for_root("workspace", rel_path)
    parts = clean.split("/")
    dir_parts, leaf = parts[:-1], parts[-1]
    try:
        parent_fd = _open_dir_nofollow(ws_root, dir_parts, create=False)
    except FileNotFoundError:
        _fail(f"工作区文件不存在：{rel_path}", error_type="FileNotFoundError")
        raise AssertionError("unreachable")
    try:
        try:
            st = os.lstat(leaf, dir_fd=parent_fd)
        except FileNotFoundError:
            _fail(f"工作区文件不存在：{rel_path}", error_type="FileNotFoundError")
            raise AssertionError("unreachable")
        if stat.S_ISLNK(st.st_mode):
            _fail("不允许访问或操作符号链接路径")
        if stat.S_ISDIR(st.st_mode):
            _fail(f"不允许删除目录：{rel_path}")
        if not stat.S_ISREG(st.st_mode):
            _fail(f"目标不是常规文件：{rel_path}")
        os.unlink(leaf, dir_fd=parent_fd)
    finally:
        os.close(parent_fd)
    _emit({"ok": True})


def _cmd_move(args: list[str]) -> None:
    if len(args) != 3:
        _fail("move 参数数量无效")
    src_rel, dst_rel, overwrite_flag = args
    overwrite = overwrite_flag == "1"
    ws_root, src_clean = _normalize_for_root("workspace", src_rel)
    _, dst_clean = _normalize_for_root("workspace", dst_rel)
    src_parts = src_clean.split("/")
    dst_parts = dst_clean.split("/")
    try:
        src_parent_fd = _open_dir_nofollow(ws_root, src_parts[:-1], create=False)
    except FileNotFoundError:
        _fail(f"工作区源文件不存在：{src_rel}", error_type="FileNotFoundError")
        raise AssertionError("unreachable")
    try:
        try:
            src_st = os.lstat(src_parts[-1], dir_fd=src_parent_fd)
        except FileNotFoundError:
            _fail(f"工作区源文件不存在：{src_rel}", error_type="FileNotFoundError")
            raise AssertionError("unreachable")
        if stat.S_ISLNK(src_st.st_mode):
            _fail("不允许访问或操作符号链接路径")
        if stat.S_ISDIR(src_st.st_mode):
            _fail(f"不允许移动目录：{src_rel}")
        if not stat.S_ISREG(src_st.st_mode):
            _fail(f"源路径不是常规文件：{src_rel}")

        dst_parent_fd = _open_dir_nofollow(ws_root, dst_parts[:-1], create=True)
        try:
            try:
                dst_st = os.lstat(dst_parts[-1], dir_fd=dst_parent_fd)
                if stat.S_ISLNK(dst_st.st_mode):
                    _fail("不允许访问或操作符号链接路径")
                if stat.S_ISDIR(dst_st.st_mode):
                    _fail(f"目标路径已存在同名目录：{dst_rel}")
                if not overwrite:
                    _fail(f"目标文件已存在：{dst_rel}")
            except FileNotFoundError:
                pass
            os.replace(src_parts[-1], dst_parts[-1], src_dir_fd=src_parent_fd, dst_dir_fd=dst_parent_fd)
            os.chmod(dst_parts[-1], 0o644, dir_fd=dst_parent_fd)
            final_size = int(os.lstat(dst_parts[-1], dir_fd=dst_parent_fd).st_size)
        finally:
            os.close(dst_parent_fd)
    finally:
        os.close(src_parent_fd)
    _emit({"ok": True, "byte_size": final_size})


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
                rel = os.path.relpath(full, base).replace(os.sep, "/")
                try:
                    fd = os.open(full, os.O_RDONLY | os.O_NOFOLLOW)
                except OSError:
                    continue
                try:
                    st = os.fstat(fd)
                    if not stat.S_ISREG(st.st_mode):
                        continue
                    count += 1
                    total += int(st.st_size)
                    if count > max_files or total > max_bytes:
                        _fail("导出工作区快照超出文件数量或容量上限")
                    info = tarfile.TarInfo(name=rel)
                    info.size = int(st.st_size)
                    info.mode = 0o644
                    with os.fdopen(fd, "rb") as stream:
                        fd = -1
                        tf.addfile(info, stream)
                finally:
                    if fd >= 0:
                        os.close(fd)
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
            raw_name = member.name
            while raw_name.startswith("./"):
                raw_name = raw_name[2:]
            if not raw_name or raw_name.startswith("/") or raw_name.startswith("\\"):
                _fail(f"快照路径非法：{member.name}")
            clean = normalize_workspace_relpath(raw_name, allow_root=False, strip_prefix=False)
            if member.size < 0 or member.size > max_bytes:
                _fail(f"快照文件体积非法：{clean}")
            stream = tf.extractfile(member)
            if stream is None:
                continue
            data = stream.read(max_bytes - total + 1)
            count += 1
            total += len(data)
            if count > max_files or total > max_bytes:
                _fail("工作区快照超过安全恢复容量上限")
            parts = clean.split("/")
            parent_fd = _open_dir_nofollow(ws_root, parts[:-1], create=True)
            try:
                tmp_name = f".yp-tmp-{uuid4().hex}"
                tmp_fd = os.open(tmp_name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o644, dir_fd=parent_fd)
                try:
                    with os.fdopen(tmp_fd, "wb") as out:
                        tmp_fd = -1
                        out.write(data)
                        os.fchmod(out.fileno(), 0o644)
                    os.replace(tmp_name, parts[-1], src_dir_fd=parent_fd, dst_dir_fd=parent_fd)
                except BaseException:
                    if tmp_fd >= 0:
                        os.close(tmp_fd)
                    try:
                        os.unlink(tmp_name, dir_fd=parent_fd)
                    except OSError:
                        pass
                    raise
            finally:
                os.close(parent_fd)
    _emit({"ok": True, "file_count": count, "total_bytes": total})


def main(argv: list[str]) -> None:
    if len(argv) < 2:
        _fail("缺少子命令")
    subcmd = argv[1]
    rest = argv[2:]
    try:
        if subcmd == "check_read":
            _cmd_check_read(rest)
        elif subcmd == "copy_read":
            _cmd_copy_read(rest)
        elif subcmd == "write":
            _cmd_write(rest)
        elif subcmd == "write_ro":
            _cmd_write_ro(rest)
        elif subcmd == "delete":
            _cmd_delete(rest)
        elif subcmd == "move":
            _cmd_move(rest)
        elif subcmd == "export_tar":
            _cmd_export_tar(rest)
        elif subcmd == "import_tar":
            _cmd_import_tar(rest)
        else:
            _fail(f"未知子命令：{subcmd}")
    except FileNotFoundError as exc:
        _fail(str(exc), error_type="FileNotFoundError")
    except (ValueError, TypeError, tarfile.TarError) as exc:
        _fail(str(exc), error_type="ValueError")
    except OSError as exc:
        if exc.errno in (errno.ELOOP, errno.ENOTDIR):
            _fail("不允许访问或操作符号链接路径", error_type="ValueError")
        _fail(str(exc), error_type="OSError")


if __name__ == "__main__":
    main(sys.argv)
