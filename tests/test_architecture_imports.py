# -*- coding: utf-8 -*-
"""验证单向分层依赖及核心运行模块与工作区业务的隔离。"""

import ast
from pathlib import Path

APP_ROOT = Path(__file__).resolve().parent.parent / "app"


def _imported_modules(path: Path) -> list[tuple[int, str]]:
    """通过 AST 扫描文件内顶层与延迟导入的模块路径。"""
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    found: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                found.append((node.lineno, alias.name))
        elif isinstance(node, ast.ImportFrom) and node.module:
            found.append((node.lineno, node.module))
    return found


def _assert_no_forbidden_imports(directory: Path, forbidden_prefixes: tuple[str, ...]) -> None:
    """断言指定目录下所有 Python 模块均未引用禁止的上层或跨域包。"""
    violations: list[str] = []
    for path in sorted(directory.rglob("*.py")):
        rel = path.relative_to(APP_ROOT.parent)
        for lineno, module_name in _imported_modules(path):
            if any(module_name == prefix or module_name.startswith(f"{prefix}.") for prefix in forbidden_prefixes):
                violations.append(f"{rel}:{lineno} -> {module_name}")
    assert not violations, "发现违背依赖方向的导入:\n" + "\n".join(violations)


def test_services_never_import_api() -> None:
    """服务层禁止反向依赖 FastAPI 路由与接口层。"""
    _assert_no_forbidden_imports(APP_ROOT / "services", ("app.api",))


def test_models_never_import_api_or_services() -> None:
    """持久化模型层禁止依赖服务层或接口层。"""
    _assert_no_forbidden_imports(APP_ROOT / "models", ("app.api", "app.services"))


def test_schemas_never_import_api_or_services() -> None:
    """数据契约层禁止依赖服务层或接口层。"""
    _assert_no_forbidden_imports(APP_ROOT / "schemas", ("app.api", "app.services"))


def test_core_modules_never_import_api_or_services() -> None:
    """核心基础设施层禁止依赖服务层或接口层。"""
    _assert_no_forbidden_imports(APP_ROOT / "core", ("app.api", "app.services"))


def test_run_core_never_imports_workspace_modules() -> None:
    """核心运行生命周期与调度分发模块禁止硬编码耦合工作区业务。"""
    forbidden = (
        "app.services.workspace",
        "app.models.workspace",
    )
    for filename in ("run_manager.py", "run_dispatcher.py"):
        path = APP_ROOT / "services" / filename
        hits = [
            f"{filename}:{lineno} -> {mod}"
            for lineno, mod in _imported_modules(path)
            if any(mod == prefix or mod.startswith(prefix) for prefix in forbidden)
        ]
        assert not hits, "核心 Run 模块直接依赖工作区模块:\n" + "\n".join(hits)
