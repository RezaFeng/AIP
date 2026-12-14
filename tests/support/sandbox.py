from app.services.sandbox.contract import SandboxFileEntry


def _entries(files: dict[str, bytes]) -> list[SandboxFileEntry]:
    return [SandboxFileEntry(path=path, byte_size=len(data)) for path, data in sorted(files.items())]


def _read(files: dict[str, bytes], path: str) -> bytes:
    if path not in files:
        raise FileNotFoundError(path)
    return files[path]


class InMemorySandboxFiles:
    def __init__(self) -> None:
        self.files: dict[str, bytes] = {}
        self.inputs: dict[str, bytes] = {}
        self.skills: dict[str, bytes] = {}

    async def write_file(self, rel_path: str, data: bytes, *, append: bool = False) -> int:
        self.files[rel_path] = self.files.get(rel_path, b"") + data if append else data
        return len(self.files[rel_path])

    async def read_file(self, rel_path: str) -> bytes:
        return _read(self.files, rel_path)

    async def list_files(self) -> list[SandboxFileEntry]:
        return _entries(self.files)

    async def write_input_file(self, filename: str, data: bytes) -> int:
        self.inputs[filename] = data
        return len(data)

    async def read_input_file(self, filename: str) -> bytes:
        return _read(self.inputs, filename)

    async def delete_input_file(self, filename: str) -> None:
        self.inputs.pop(filename, None)

    async def list_input_files(self) -> list[SandboxFileEntry]:
        return _entries(self.inputs)

    async def write_skill_file(self, rel_path: str, data: bytes) -> int:
        self.skills[rel_path] = data
        return len(data)

    async def read_skill_file(self, rel_path: str) -> bytes:
        return _read(self.skills, rel_path)

    async def delete_skill_file(self, rel_path: str) -> None:
        self.skills.pop(rel_path, None)

    async def list_skill_files(self) -> list[SandboxFileEntry]:
        return _entries(self.skills)
