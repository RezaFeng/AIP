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


def _all_app_modules() -> dict[str, Path]:
    """收集 app 目录下所有 Python 模块名与路径映射。"""
    modules: dict[str, Path] = {}
    for path in sorted(APP_ROOT.rglob("*.py")):
        rel = path.relative_to(APP_ROOT)
        module = "app." + ".".join(rel.with_suffix("").parts)
        if module.endswith(".__init__"):
            module = module[:-9]
        modules[module] = path
    return modules


def test_api_v1_routers_never_cross_import() -> None:
    """HTTP 接口路由模块禁止横向依赖其他路由模块，共享逻辑必须下沉到服务层。"""
    violations: list[str] = []
    api_v1_dir = APP_ROOT / "api" / "v1"
    for path in sorted(api_v1_dir.glob("*.py")):
        if path.name == "__init__.py":
            continue
        rel = path.relative_to(APP_ROOT.parent)
        for lineno, module_name in _imported_modules(path):
            if module_name == "app.api.v1" or module_name.startswith("app.api.v1."):
                violations.append(f"{rel}:{lineno} -> {module_name}")
    assert not violations, "接口层存在路由间横向依赖:\n" + "\n".join(violations)


def test_no_cross_module_private_imports() -> None:
    """跨模块禁止导入单下划线私有符号，共享能力须声明公开接口。"""
    violations: list[str] = []
    for path in sorted(APP_ROOT.rglob("*.py")):
        rel = path.relative_to(APP_ROOT.parent)
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module and node.module.startswith("app."):
                for alias in node.names:
                    if alias.name.startswith("_") and not alias.name.startswith("__"):
                        violations.append(f"{rel}:{node.lineno} -> {node.module}.{alias.name}")
    assert not violations, "发现跨模块私有符号导入:\n" + "\n".join(violations)


def test_no_function_local_app_imports() -> None:
    """函数或协程内部禁止延迟导入 app 模块以掩盖循环依赖。"""
    violations: list[str] = []

    def scan(node: ast.AST, rel: Path, *, in_function: bool = False) -> None:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            in_function = True
        if in_function:
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name == "app" or alias.name.startswith("app."):
                        violations.append(f"{rel}:{node.lineno} -> {alias.name}")
            elif isinstance(node, ast.ImportFrom) and node.module and (node.module == "app" or node.module.startswith("app.")):
                violations.append(f"{rel}:{node.lineno} -> {node.module}")
        for child in ast.iter_child_nodes(node):
            scan(child, rel, in_function=in_function)

    for path in sorted(APP_ROOT.rglob("*.py")):
        rel = path.relative_to(APP_ROOT.parent)
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        scan(tree, rel)
    assert not violations, "发现函数内延迟导入 app 模块:\n" + "\n".join(violations)


def test_app_module_dependency_graph_is_acyclic() -> None:
    """全应用内部模块依赖图必须是严格有向无环图，不允许任何跨模块强连通环。"""
    modules = _all_app_modules()
    edges: dict[str, set[str]] = {module: set() for module in modules}
    for module, path in modules.items():
        for _, target in _imported_modules(path):
            if target in modules and target != module:
                edges[module].add(target)

    index = 0
    indices: dict[str, int] = {}
    lowlink: dict[str, int] = {}
    stack: list[str] = []
    on_stack: set[str] = set()
    cycles: list[list[str]] = []

    def strongconnect(node: str) -> None:
        nonlocal index
        indices[node] = lowlink[node] = index
        index += 1
        stack.append(node)
        on_stack.add(node)
        for neighbor in sorted(edges[node]):
            if neighbor not in indices:
                strongconnect(neighbor)
                lowlink[node] = min(lowlink[node], lowlink[neighbor])
            elif neighbor in on_stack:
                lowlink[node] = min(lowlink[node], indices[neighbor])
        if lowlink[node] == indices[node]:
            component: list[str] = []
            while True:
                member = stack.pop()
                on_stack.remove(member)
                component.append(member)
                if member == node:
                    break
            if len(component) > 1:
                cycles.append(sorted(component))

    for module in sorted(modules):
        if module not in indices:
            strongconnect(module)

    assert not cycles, "模块依赖图存在强连通环:\n" + "\n".join(" <-> ".join(cycle) for cycle in cycles)


def test_enums_package_has_no_barrel_reexports() -> None:
    """核心枚举包必须按领域拆分且保持 __init__.py 为空，禁止根模块重导出。"""
    assert not (APP_ROOT / "core" / "enums.py").exists()
    init_path = APP_ROOT / "core" / "enums" / "__init__.py"
    assert init_path.is_file()
    init_tree = ast.parse(init_path.read_text(encoding="utf-8"), filename=str(init_path))
    non_doc_nodes = [
        node
        for node in init_tree.body
        if not (isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant) and isinstance(node.value.value, str))
    ]
    assert not non_doc_nodes, "app/core/enums/__init__.py 必须为空且禁止重导出"
    violations: list[str] = []
    for path in sorted(APP_ROOT.rglob("*.py")):
        rel = path.relative_to(APP_ROOT.parent)
        for lineno, module_name in _imported_modules(path):
            if module_name == "app.core.enums":
                violations.append(f"{rel}:{lineno} -> {module_name}")
    assert not violations, "发现直接导入 app.core.enums 根模块:\n" + "\n".join(violations)


def _is_get_config_call(node: ast.Call) -> bool:
    """判断调用节点是否直接调用或经属性访问调用 get_config。"""
    if isinstance(node.func, ast.Name):
        return node.func.id == "get_config"
    if isinstance(node.func, ast.Attribute):
        return node.func.attr == "get_config"
    return False


def _collect_module_level_get_config_calls(node: ast.AST, found: list[int]) -> None:
    """在模块作用域收集 get_config() 调用行号，跳过函数与 Lambda 体内执行路径。"""
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
        return
    if isinstance(node, ast.Call) and _is_get_config_call(node):
        found.append(node.lineno)
    for child in ast.iter_child_nodes(node):
        _collect_module_level_get_config_calls(child, found)


def test_services_never_import_or_call_get_config() -> None:
    """服务层禁止导入 app.core.config 或调用 get_config()，配置必须经领域配置对象显式注入。"""
    violations: list[str] = []
    for path in sorted((APP_ROOT / "services").rglob("*.py")):
        rel = path.relative_to(APP_ROOT.parent)
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if alias.name == "app.core.config" or alias.name.startswith("app.core.config."):
                        violations.append(f"{rel}:{node.lineno} import {alias.name}")
            elif isinstance(node, ast.ImportFrom):
                if node.module and (node.module == "app.core.config" or node.module.startswith("app.core.config.")):
                    violations.append(f"{rel}:{node.lineno} from {node.module} import ...")
                elif any(alias.name == "get_config" for alias in node.names):
                    violations.append(f"{rel}:{node.lineno} import get_config")
            elif isinstance(node, ast.Call) and _is_get_config_call(node):
                violations.append(f"{rel}:{node.lineno} call get_config()")
    assert not violations, "服务层存在违例配置访问:\n" + "\n".join(violations)


def test_no_module_level_get_config_in_services_or_api() -> None:
    """服务层与接口层禁止在模块导入期调用 get_config()，避免冻结全局状态与测试隔离冲突。"""
    violations: list[str] = []
    for subpkg in ("services", "api"):
        for path in sorted((APP_ROOT / subpkg).rglob("*.py")):
            rel = path.relative_to(APP_ROOT.parent)
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            lines: list[int] = []
            _collect_module_level_get_config_calls(tree, lines)
            for lineno in sorted(lines):
                violations.append(f"{rel}:{lineno}")
    assert not violations, "模块顶层存在 get_config() 调用:\n" + "\n".join(violations)
