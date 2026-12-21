"""收集 worker 标准流，并在同一日志文件中循环保留最新内容。"""

import atexit
from contextlib import suppress
import fcntl
import os
from pathlib import Path
import sys
import threading


def _align_tail(content: bytes) -> bytes:
    nl = content.find(b"\n", 0, 4096)
    if 0 <= nl < len(content) - 1:
        return content[nl + 1 :]
    i = 0
    while i < len(content) and 0x80 <= content[i] <= 0xBF:
        i += 1
    return content[i:]


class WorkerLogCapture:
    def __init__(self, path: Path, max_bytes: int) -> None:
        if max_bytes <= 0:
            raise ValueError("worker 日志容量必须大于零")
        self.max_bytes, self._closed = max_bytes, False
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        self._log_fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o600)
        try:
            self._append(b"")
        except BaseException:
            os.close(self._log_fd)
            raise
        self._read_fd, write_fd = os.pipe()
        self._error_fd = os.dup(2)
        sys.stdout.flush()
        sys.stderr.flush()
        try:
            os.dup2(write_fd, 1)
            os.dup2(write_fd, 2)
        finally:
            os.close(write_fd)
        self._thread = threading.Thread(target=self._drain, name="worker-log-writer", daemon=True)
        self._thread.start()
        atexit.register(self.close)

    def _write_all(self, content: bytes) -> None:
        rem = memoryview(content)
        while rem:
            written = os.write(self._log_fd, rem)
            if written == 0:
                raise OSError("worker 日志写入未取得进展")
            rem = rem[written:]

    def _append(self, content: bytes) -> None:
        if len(content) >= self.max_bytes:
            content = _align_tail(content[-self.max_bytes :])
        fcntl.flock(self._log_fd, fcntl.LOCK_EX)
        try:
            size = os.fstat(self._log_fd).st_size
            if size + len(content) > self.max_bytes:
                retained = min(self.max_bytes * 9 // 10, self.max_bytes - len(content))
                tail = os.pread(self._log_fd, retained, size - retained) if retained else b""
                content = _align_tail(tail + content)
                os.ftruncate(self._log_fd, 0)
            self._write_all(content)
        finally:
            fcntl.flock(self._log_fd, fcntl.LOCK_UN)

    def _drain(self) -> None:
        try:
            while content := os.read(self._read_fd, 64 * 1024):
                self._append(content)
        except OSError:
            with suppress(OSError):
                os.write(self._error_fd, "worker 日志写入失败，请检查日志目录空间与权限。\n".encode())
        finally:
            for fd in (self._read_fd, self._log_fd, self._error_fd):
                os.close(fd)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        for stream in (sys.stdout, sys.stderr):
            with suppress(OSError, ValueError):
                stream.flush()
        fd = os.open(os.devnull, os.O_WRONLY)
        try:
            os.dup2(fd, 1)
            os.dup2(fd, 2)
        finally:
            os.close(fd)
        self._thread.join(timeout=5)
