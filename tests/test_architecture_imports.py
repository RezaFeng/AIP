import ast
import importlib
import inspect
import re
from dataclasses import fields as dataclass_fields
from pathlib import Path
from typing import Any, cast

from pydantic import BaseModel

import app.models  # noqa: F401
from app.core.config import BaseConfig
from app.core.settings import AppSettings
from app.models.base import Base

REPO_ROOT = Path(__file__).resolve().parent.parent
APP_ROOT = REPO_ROOT / "app"


def _imported_modules(path: Path) -> list[tuple[int, str]]:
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
    violations: list[str] = []
    for path in sorted(directory.rglob("*.py")):
        rel = path.relative_to(APP_ROOT.parent)
        for lineno, module_name in _imported_modules(path):
            if any(module_name == prefix or module_name.startswith(f"{prefix}.") for prefix in forbidden_prefixes):
                violations.append(f"{rel}:{lineno} -> {module_name}")
    assert not violations, "发现违背依赖方向的导入:\n" + "\n".join(violations)


def test_services_never_import_api() -> None:
    _assert_no_forbidden_imports(APP_ROOT / "services", ("app.api",))


def test_models_never_import_api_or_services() -> None:
    _assert_no_forbidden_imports(APP_ROOT / "models", ("app.api", "app.services"))


def test_schemas_never_import_api_or_services() -> None:
    _assert_no_forbidden_imports(APP_ROOT / "schemas", ("app.api", "app.services"))


def test_core_modules_never_import_api_or_services() -> None:
    _assert_no_forbidden_imports(APP_ROOT / "core", ("app.api", "app.services"))


def test_app_never_imports_legacy_langchain_or_psycopg() -> None:
    """全局强约束：整个 app/ 与 tests/ 目录禁止导入任何 LangChain、LangGraph、deepagents、psycopg、MySQL 驱动或已退役观测包。"""
    forbidden = (
        "langchain",
        "langchain_core",
        "langgraph",
        "deepagents",
        "psycopg",
        "psycopg_pool",
        "asyncmy",
        "pymysql",
        "app.services.observability",
        "app.models.observability",
        "app.schemas.observability",
        "app.core.enums.observability",
    )
    _assert_no_forbidden_imports(APP_ROOT, forbidden)
    _assert_no_forbidden_imports(REPO_ROOT / "tests", forbidden)


def test_purified_backend_architecture_invariants() -> None:
    """强约束：单仓目录结构（后端核心 + 统一前端 web/）与已彻底删除的过渡模块/模型不得回潮。"""
    for removed_rel in (
        "deploy",
        "loom_cli",
        "scripts",
        "postman",
        "Makefile",
        "local_run.py",
        "Dockerfile",
        "docker-compose.yml",
        "app/assembly.py",
        "app/utils",
        "app/core/redaction.py",
        "app/api/v2/ag_ui.py",
        "app/services/observability",
        "app/services/runs",
        "app/services/harness/loop.py",
        "app/services/harness/engine.py",
        "app/services/tools/policy.py",
        "app/services/tools/authorization.py",
        "app/services/tools/approval.py",
        "app/services/tools/registry.py",
        "app/services/tools/call_runner.py",
        "app/services/tools/assembly.py",
        "app/services/tools/user_tools.py",
        "app/services/tools/builtin/tool_results.py",
        "app/services/tools/builtin/session_files.py",
        "app/services/sandbox/contract.py",
        "app/services/sandbox/sessions.py",
        "app/services/sandbox/bwrap.py",
        "app/services/sandbox/opensandbox.py",
        "app/services/sandbox/script_runner.py",
        "app/services/sandbox/grep_kernel.py",
        "app/services/worker/runtime.py",
        "app/services/worker/queue.py",
        "app/services/worker/lease.py",
        "tests/observability",
    ):
        assert not (REPO_ROOT / removed_rel).exists(), f"已清理目录或文件不应存在: {removed_rel}"

    assert (REPO_ROOT / "web" / "package.json").is_file()
    assert (REPO_ROOT / "docker" / "docker-compose.yml").is_file()
    assert (APP_ROOT / "composition.py").is_file()
    assert (APP_ROOT / "core" / "registry.py").is_file()
    assert (APP_ROOT / "core" / "execution.py").is_file()
    assert (APP_ROOT / "core" / "concurrency.py").is_file()
    assert (APP_ROOT / "core" / "telemetry.py").is_file()

    # ORM 模型表集合精确收口为 53 张（迁移 024 已移除 loom_workspace_merge_intent 与 loom_agent_run_event_seq），已删除表不得回潮
    assert len(Base.metadata.tables) == 53, f"ORM 表数量应为 53，实际 {len(Base.metadata.tables)}: {sorted(Base.metadata.tables)}"
    for required_table in (
        "loom_project",
        "loom_project_file",
        "loom_tenant",
        "loom_org_unit",
        "loom_tenant_member",
        "loom_member_org_affiliation",
        "loom_role",
        "loom_role_binding",
        "loom_resource_grant",
        "loom_approval_ticket",
        "loom_mcp_user_credential",
        "loom_external_identity",
        "loom_memory_scope",
        "loom_memory_item",
        "loom_memory_evidence",
        "loom_memory_job",
        "loom_thread_message_chunk",
        "loom_session_inbox_event",
        "loom_run_tool_action",
    ):
        assert required_table in Base.metadata.tables, f"缺少核心业务表: {required_table}"
    for removed_table in (
        "loom_artifact_owner_lock",
        "loom_artifact_source",
        "loom_run_artifact_read",
        "loom_mcp_connection_share",
        "loom_memory_projection",
        "loom_workspace_merge_intent",
        "loom_agent_run_event_seq",
    ):
        assert removed_table not in Base.metadata.tables, f"已删除表不应存在于 ORM 元数据: {removed_table}"

    forbidden_tokens = re.compile(
        r"\b(?:StreamingThinkParser|ToolExecutionGate|ToolExecutionLease|ToolInvocation"
        r"|AgentRunPublicHistory|graph_interrupt_id|AgentRunSpan|TraceSpan"
        r"|ArtifactOwnerLock|ArtifactSource|RunArtifactRead|ScriptLanguage"
        r"|run_ephemeral_command|record_run_artifact_read|load_read_source_artifact_ids"
        r"|using_s3|artifact_root|ARTIFACT_STORAGE_DIR|ARTIFACT_STORAGE_BACKEND"
        r"|migrate_local_artifacts_to_s3|prune_local_derived_cache"
        r"|MemoryProjection|DistributedRateGovernor|REDIS_ENABLED|SQLITE_DATABASE"
        r"|WORKER_SNAPSHOT_ARCHIVE_TO_S3)\b"
    )
    hits: list[str] = []
    verified_cap_allowed = {
        Path("app/models/provider.py"),
        Path("app/schemas/provider.py"),
        Path("app/services/providers/availability.py"),
        Path("app/services/providers/catalog.py"),
    }
    verified_cap_bypass: list[str] = []
    for path in sorted(APP_ROOT.rglob("*.py")):
        rel = path.relative_to(REPO_ROOT)
        for lineno, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            match = forbidden_tokens.search(line)
            if match:
                hits.append(f"{rel}:{lineno} -> {match.group(0)}")
            if "verified_capabilities" in line and rel not in verified_cap_allowed:
                verified_cap_bypass.append(f"{rel}:{lineno}")
    assert not hits, "生产代码检测到已删除遗留符号:\n" + "\n".join(hits)
    assert not verified_cap_bypass, "禁止绕过 effective_capabilities() 直接读取 verified_capabilities:\n" + "\n".join(verified_cap_bypass)


def test_app_never_imports_pydantic_ai_test_models() -> None:
    """全局强约束：整个 app/ 生产代码禁止导入 pydantic_ai 测试模型（FunctionModel / TestModel）。"""
    _assert_no_forbidden_imports(
        APP_ROOT,
        (
            "pydantic_ai.models.function",
            "pydantic_ai.models.test",
        ),
    )


def test_run_core_and_worker_boundaries() -> None:
    runtime_dir = APP_ROOT / "services" / "runtime"
    _assert_empty_init(runtime_dir / "__init__.py")
    _assert_empty_init(runtime_dir / "streaming" / "__init__.py")
    _assert_no_forbidden_imports(
        runtime_dir,
        (
            "app.services.sessions",
            "app.services.orchestration",
            "app.services.worker",
            "app.services.mcp",
            "app.services.skills",
            "app.services.spaces",
            "app.services.projects",
            "app.services.automations",
            "app.services.memory",
            "app.models.orchestration",
            "app.models.session",
            "app.models.space",
            "app.models.project",
            "app.models.automation",
            "app.models.mcp",
            "app.models.skill",
            "app.models.artifact",
            "app.models.memory",
        ),
    )

    assert not (APP_ROOT / "services" / "runs").exists(), "旧版 app/services/runs 目录应已完全迁入 app/services/runtime"
    assert not (APP_ROOT / "tasks").exists(), "旧版 app/tasks 目录应已彻底清理"
    assert not (APP_ROOT / "cli").exists(), "旧版 app/cli 目录应已收口为 app/worker.py 与 app/ops.py"

    services_dir = APP_ROOT / "services"
    worker_violations: list[str] = []
    for path in sorted(services_dir.rglob("*.py")):
        rel = path.relative_to(services_dir)
        if rel.parts and rel.parts[0] == "worker":
            continue
        for lineno, mod in _imported_modules(path):
            if mod == "app.services.worker" or mod.startswith("app.services.worker."):
                worker_violations.append(f"app/services/{rel}:{lineno} -> {mod}")
    assert not worker_violations, "服务域禁止反向依赖后台 worker 调度层:\n" + "\n".join(worker_violations)

    for lower_domain in ("auth", "harness", "providers", "sandbox", "artifacts", "skills", "mcp", "tools"):
        _assert_no_forbidden_imports(
            APP_ROOT / "services" / lower_domain,
            ("app.services.runtime",),
        )


def test_worker_stays_pure_and_encapsulated() -> None:
    worker_dir = APP_ROOT / "services" / "worker"
    subdirs = [p.name for p in worker_dir.iterdir() if p.is_dir() and p.name != "__pycache__"]
    assert not subdirs, f"app/services/worker/ 禁止子目录: {subdirs}"
    _assert_empty_init(worker_dir / "__init__.py")
    files = {p.name for p in worker_dir.glob("*.py")}
    expected = {
        "__init__.py",
        "scheduler.py",
        "admission.py",
        "executor.py",
        "monitor.py",
        "maintenance.py",
    }
    assert files == expected, f"app/services/worker/ 仅允许 5 个平铺领域模块: {files ^ expected}"
    _assert_no_forbidden_imports(
        worker_dir,
        (
            "app.services.orchestration",
            "app.models.orchestration",
            "app.services.sessions",
            "app.models.session",
            "app.services.artifacts",
            "app.models.artifact",
            "app.services.sandbox",
            "app.services.mcp",
            "app.models.mcp",
            "app.services.skills",
            "app.models.skill",
            "app.services.spaces",
            "app.models.space",
            "app.services.projects",
            "app.models.project",
        ),
    )

    lease_model_violations: list[str] = []
    for path in sorted(APP_ROOT.rglob("*.py")):
        rel = path.relative_to(APP_ROOT.parent)
        parts = rel.parts
        if len(parts) >= 3 and parts[1] == "models":
            continue
        if len(parts) >= 4 and parts[1] == "services" and parts[2] == "worker":
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module in ("app.models.run", "app.models"):
                for alias in node.names:
                    if alias.name == "DistributedLease":
                        lease_model_violations.append(f"{rel}:{node.lineno} -> {node.module}.{alias.name}")
    assert not lease_model_violations, "DistributedLease 仅允许在 app/services/worker/ 与 app/models/ 内部访问:\n" + "\n".join(lease_model_violations)


def _all_app_modules() -> dict[str, Path]:
    modules: dict[str, Path] = {}
    for path in sorted(APP_ROOT.rglob("*.py")):
        rel = path.relative_to(APP_ROOT)
        module = "app." + ".".join(rel.with_suffix("").parts)
        if module.endswith(".__init__"):
            module = module[:-9]
        modules[module] = path
    return modules


def test_api_v2_routers_never_cross_import() -> None:
    assert not (APP_ROOT / "api" / "v1").exists(), "旧版 app/api/v1 目录应已彻底清理"
    assert not (APP_ROOT / "core" / "response.py").exists(), "旧版 app/core/response.py 应已彻底清理"
    violations: list[str] = []
    api_v2_dir = APP_ROOT / "api" / "v2"
    for path in sorted(api_v2_dir.glob("*.py")):
        if path.name == "__init__.py":
            continue
        rel = path.relative_to(APP_ROOT.parent)
        for lineno, module_name in _imported_modules(path):
            if module_name == "app.api.v2" or module_name.startswith("app.api.v2."):
                violations.append(f"{rel}:{lineno} -> {module_name}")
    assert not violations, "接口层存在路由间横向依赖:\n" + "\n".join(violations)


def test_api_v2_all_routers_stay_thin() -> None:
    """所有 v2 路由必须保持薄层，不得直接依赖 SQLAlchemy 查询语句或非认证 ORM 模型。"""
    api_v2_dir = APP_ROOT / "api" / "v2"
    violations: list[str] = []
    for router_path in sorted(api_v2_dir.glob("*.py")):
        if router_path.name == "__init__.py":
            continue
        rel = router_path.relative_to(APP_ROOT.parent)
        tree = ast.parse(router_path.read_text(encoding="utf-8"), filename=str(router_path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    mod = alias.name
                    if mod == "sqlalchemy" or mod.startswith("sqlalchemy."):
                        violations.append(f"{rel}:{node.lineno} -> {mod}")
            elif isinstance(node, ast.ImportFrom) and node.module:
                mod = node.module
                if mod == "sqlalchemy.ext.asyncio":
                    disallowed = [a.name for a in node.names if a.name not in ("AsyncSession", "async_sessionmaker")]
                    if disallowed:
                        violations.append(f"{rel}:{node.lineno} -> {mod}.{','.join(disallowed)}")
                elif mod == "sqlalchemy" or mod.startswith("sqlalchemy."):
                    violations.append(f"{rel}:{node.lineno} -> {mod}")
                elif mod.startswith("app.models.") and mod != "app.models.auth":
                    violations.append(f"{rel}:{node.lineno} -> {mod}")
    assert not violations, "v2 薄路由禁止直接依赖 SQLAlchemy 查询或业务 ORM:\n" + "\n".join(violations)


def test_api_v2_http_methods_and_response_models() -> None:
    """全局强约束：禁止 DELETE/PUT/PATCH，所有 JSON 路由必须声明 response_model。"""
    from fastapi.responses import FileResponse, Response, StreamingResponse
    from fastapi.routing import APIRoute
    from app.main import app

    forbidden_methods = {"DELETE", "PUT", "PATCH"}
    method_violations: list[str] = []
    model_violations: list[str] = []
    for route in app.routes:
        if not isinstance(route, APIRoute):
            continue
        bad_methods = sorted(set(route.methods or ()) & forbidden_methods)
        if bad_methods:
            method_violations.append(f"{route.path} -> {bad_methods}")
        if not route.include_in_schema:
            continue
        if route.status_code == 204:
            continue
        if route.response_class in (Response, StreamingResponse, FileResponse):
            continue
        if route.response_model is None:
            model_violations.append(f"{sorted(route.methods or ())} {route.path}")
    assert not method_violations, "检测到内网禁用的 HTTP 方法（DELETE/PUT/PATCH）:\n" + "\n".join(method_violations)
    assert not model_violations, "以下 JSON 路由未声明 response_model:\n" + "\n".join(model_violations)


def test_no_cross_module_private_imports() -> None:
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
    assert not (APP_ROOT / "core" / "enums.py").exists()
    init_path = APP_ROOT / "core" / "enums" / "__init__.py"
    assert init_path.is_file()
    init_tree = ast.parse(init_path.read_text(encoding="utf-8"), filename=str(init_path))
    non_doc_nodes = [
        node for node in init_tree.body if not (isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant) and isinstance(node.value.value, str))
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
    if isinstance(node.func, ast.Name):
        return node.func.id == "get_config"
    if isinstance(node.func, ast.Attribute):
        return node.func.attr == "get_config"
    return False


def _collect_module_level_get_config_calls(node: ast.AST, found: list[int]) -> None:
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
        return
    if isinstance(node, ast.Call) and _is_get_config_call(node):
        found.append(node.lineno)
    for child in ast.iter_child_nodes(node):
        _collect_module_level_get_config_calls(child, found)


def test_services_never_import_or_call_get_config() -> None:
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


def _assert_empty_init(init_path: Path) -> None:
    assert init_path.is_file(), f"缺少 __init__.py: {init_path}"
    init_tree = ast.parse(init_path.read_text(encoding="utf-8"), filename=str(init_path))
    non_doc = [
        node for node in init_tree.body if not (isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant) and isinstance(node.value.value, str))
    ]
    assert not non_doc, f"{init_path.relative_to(APP_ROOT.parent)} 必须保持为空且禁止桶式重导出"


def test_services_organized_into_domain_subpackages() -> None:
    allowed_domains = {
        "agents",
        "artifacts",
        "auth",
        "automations",
        "harness",
        "mcp",
        "memory",
        "projects",
        "providers",
        "runtime",
        "sandbox",
        "sessions",
        "skills",
        "spaces",
        "tools",
        "worker",
    }
    services_dir = APP_ROOT / "services"
    _assert_empty_init(services_dir / "__init__.py")
    loose_files = [p.name for p in sorted(services_dir.glob("*.py")) if p.name != "__init__.py"]
    assert not loose_files, f"app/services/ 根目录禁止平铺业务文件: {loose_files}"

    subdirs = {p.name for p in services_dir.iterdir() if p.is_dir() and p.name != "__pycache__"}
    assert subdirs == allowed_domains, f"app/services/ 子包集合与登记域不一致: {subdirs ^ allowed_domains}"

    bare_targets: set[str] = {"app.services"}
    for domain in sorted(allowed_domains):
        dom_dir = services_dir / domain
        _assert_empty_init(dom_dir / "__init__.py")
        bare_targets.add(f"app.services.{domain}")
        for sub in sorted(p for p in dom_dir.iterdir() if p.is_dir() and p.name != "__pycache__"):
            _assert_empty_init(sub / "__init__.py")
            bare_targets.add(f"app.services.{domain}.{sub.name}")
            deeper = [p.name for p in sub.iterdir() if p.is_dir() and p.name != "__pycache__"]
            assert not deeper, f"app/services/{domain}/{sub.name}/ 超过最大嵌套深度（2层）: {deeper}"

    violations: list[str] = []
    for path in sorted(APP_ROOT.rglob("*.py")):
        rel = path.relative_to(APP_ROOT.parent)
        for lineno, module_name in _imported_modules(path):
            if module_name in bare_targets:
                violations.append(f"{rel}:{lineno} -> {module_name}")
    assert not violations, "禁止直接导入空服务包本身，必须导入具体模块:\n" + "\n".join(violations)


def test_models_api_schemas_stay_flat_and_isolated() -> None:
    for rel_dir in ("models", "api/v2", "schemas"):
        target = APP_ROOT / rel_dir
        nested = [p.name for p in target.iterdir() if p.is_dir() and p.name != "__pycache__"]
        assert not nested, f"app/{rel_dir}/ 须保持单层扁平，禁止子包: {nested}"

    violations: list[str] = []
    for path in sorted((APP_ROOT / "models").glob("*.py")):
        if path.name in ("__init__.py", "base.py"):
            continue
        for lineno, module_name in _imported_modules(path):
            if module_name.startswith("app.models.") and module_name != "app.models.base":
                violations.append(f"{path.name}:{lineno} -> {module_name}")
    assert not violations, "app/models 模块之间除 base 外禁止相互导入:\n" + "\n".join(violations)


def test_domain_internal_boundaries() -> None:
    internal_rules = (
        ("mcp", {"app.services.mcp.client"}),
        (
            "providers",
            {
                "app.services.providers.auth",
                "app.services.providers.client_pool",
                "app.services.providers.resilience",
            },
        ),
        (
            "sandbox",
            {
                "app.services.sandbox.backends",
                "app.services.sandbox.backends.bwrap",
                "app.services.sandbox.backends.opensandbox",
            },
        ),
        (
            "worker",
            {
                "app.services.worker.admission",
                "app.services.worker.executor",
                "app.services.worker.maintenance",
                "app.services.worker.scheduler",
            },
        ),
    )
    violations: list[str] = []
    for path in sorted(APP_ROOT.rglob("*.py")):
        rel = path.relative_to(APP_ROOT.parent)
        parts = rel.parts
        if rel == Path("app/worker.py"):
            continue
        owner_domain = parts[2] if len(parts) >= 4 and parts[1] == "services" else None
        for lineno, module_name in _imported_modules(path):
            for allowed_domain, protected in internal_rules:
                if owner_domain != allowed_domain and module_name in protected:
                    violations.append(f"{rel}:{lineno} -> {module_name}")
    assert not violations, "发现跨业务域越界导入内部实现模块:\n" + "\n".join(violations)


def test_providers_stays_pure_and_encapsulated() -> None:
    providers_dir = APP_ROOT / "services" / "providers"
    subdirs = [p.name for p in providers_dir.iterdir() if p.is_dir() and p.name != "__pycache__"]
    assert not subdirs, f"app/services/providers/ 禁止子目录: {subdirs}"
    files = {p.name for p in providers_dir.glob("*.py")}
    expected = {
        "__init__.py",
        "dialects.py",
        "auth.py",
        "client_pool.py",
        "resilience.py",
        "availability.py",
        "gateway.py",
        "probe.py",
        "catalog.py",
    }
    assert files == expected, f"app/services/providers/ 仅允许 8 个领域模块: {files ^ expected}"

    dialects_path = providers_dir / "dialects.py"
    dialects_forbidden = ("sqlalchemy", "app.models", "app.services")
    dialects_hits = [
        f"app/services/providers/dialects.py:{lineno} -> {mod}"
        for lineno, mod in _imported_modules(dialects_path)
        if any(mod == prefix or mod.startswith(f"{prefix}.") for prefix in dialects_forbidden)
    ]
    assert not dialects_hits, "app/services/providers/dialects.py 必须保持零数据库与零跨服务依赖:\n" + "\n".join(dialects_hits)

    router_forbidden = (
        "app.models.provider",
        "app.models.agent",
        "app.models.run",
    )
    router_hits: list[str] = []
    for router_name in ("providers.py", "models.py"):
        router_path = APP_ROOT / "api" / "v2" / router_name
        for lineno, mod in _imported_modules(router_path):
            if mod == "sqlalchemy" or (mod.startswith("sqlalchemy.") and mod != "sqlalchemy.ext.asyncio"):
                router_hits.append(f"app/api/v2/{router_name}:{lineno} -> {mod}")
            elif any(mod == prefix or mod.startswith(f"{prefix}.") for prefix in router_forbidden):
                router_hits.append(f"app/api/v2/{router_name}:{lineno} -> {mod}")
    assert not router_hits, "providers/models 薄路由禁止直接依赖 SQLAlchemy 查询或业务 ORM:\n" + "\n".join(router_hits)


def test_tools_domain_and_api_boundaries() -> None:
    tools_dir = APP_ROOT / "services" / "tools"
    subdirs = {p.name for p in tools_dir.iterdir() if p.is_dir() and p.name != "__pycache__"}
    assert subdirs == {"builtin"}, f"app/services/tools/ 仅允许 builtin 子包: {subdirs}"
    files = {p.name for p in tools_dir.glob("*.py")}
    expected = {"__init__.py", "definitions.py", "bindings.py", "invocation.py", "execution.py"}
    assert files == expected, f"app/services/tools/ 仅允许 4 个平铺领域模块: {files ^ expected}"
    builtin_files = {p.name for p in (tools_dir / "builtin").glob("*.py")}
    assert builtin_files == {"__init__.py", "workspace.py", "code_execution.py"}, f"app/services/tools/builtin/ 模块集合异常: {builtin_files}"

    _assert_no_forbidden_imports(
        tools_dir,
        (
            "app.services.agents",
            "app.services.harness",
            "app.services.worker",
            "app.services.sessions",
            "app.services.orchestration",
            "app.models.orchestration",
            "app.models.session",
            "app.services.skills",
            "app.services.mcp",
            "app.models.mcp",
            "app.models.skill",
            "app.services.spaces",
            "app.models.space",
            "app.services.projects",
            "app.models.project",
            "app.services.automations",
            "app.models.automation",
            "app.services.memory",
            "app.models.memory",
            "app.services.runtime.lifecycle",
            "app.services.runtime.supervision",
            "app.services.runtime.steps",
            "app.services.runtime.recovery",
            "app.services.runtime.finalization",
            "app.services.runtime.execution",
            "app.services.runtime.interrupts",
            "app.services.runtime.queries",
            "app.services.runtime.streaming",
        ),
    )
    assert not (APP_ROOT / "api" / "v2" / "tools.py").exists(), "app/api/v2/tools.py 已并入 platform.py"
    platform_api = APP_ROOT / "api" / "v2" / "platform.py"
    api_hits = [
        f"app/api/v2/platform.py:{lineno} -> {mod}"
        for lineno, mod in _imported_modules(platform_api)
        if mod == "app.services.mcp" or mod.startswith("app.services.mcp.")
    ]
    assert not api_hits, "app/api/v2/platform.py 禁止直接依赖 mcp 域:\n" + "\n".join(api_hits)


def test_sandbox_stays_pure_and_encapsulated() -> None:
    sandbox_dir = APP_ROOT / "services" / "sandbox"
    subdirs = {p.name for p in sandbox_dir.iterdir() if p.is_dir() and p.name != "__pycache__"}
    assert subdirs == {"backends"}, f"app/services/sandbox/ 仅允许 backends 子包: {subdirs}"
    _assert_empty_init(sandbox_dir / "__init__.py")
    _assert_empty_init(sandbox_dir / "backends" / "__init__.py")
    files = {p.name for p in sandbox_dir.glob("*.py")}
    expected = {"__init__.py", "compute.py", "mounts.py", "storage.py", "workspace.py", "lifecycle.py"}
    assert files == expected, f"app/services/sandbox/ 仅允许 5 个平铺领域模块: {files ^ expected}"
    backend_files = {p.name for p in (sandbox_dir / "backends").glob("*.py")}
    assert backend_files == {"__init__.py", "bwrap.py", "opensandbox.py"}, f"app/services/sandbox/backends/ 模块集合异常: {backend_files}"


def test_mcp_stays_pure_and_encapsulated() -> None:
    mcp_dir = APP_ROOT / "services" / "mcp"
    subdirs = [p.name for p in mcp_dir.iterdir() if p.is_dir() and p.name != "__pycache__"]
    assert not subdirs, f"app/services/mcp/ 禁止子目录: {subdirs}"
    files = {p.name for p in mcp_dir.glob("*.py")}
    expected = {"__init__.py", "client.py", "policy.py", "connections.py", "bindings.py", "tool_source.py"}
    assert files == expected, f"app/services/mcp/ 仅允许 5 个领域模块: {files ^ expected}"
    _assert_no_forbidden_imports(
        mcp_dir,
        (
            "app.services.harness",
            "app.services.sessions",
            "app.services.orchestration",
            "app.services.agents",
            "app.services.skills",
            "app.services.spaces",
            "app.models.space",
            "app.services.projects",
            "app.models.project",
            "app.services.worker",
        ),
    )
    client_path = mcp_dir / "client.py"
    client_forbidden = ("sqlalchemy", "app.models", "app.services.runtime", "app.services.harness")
    client_hits = [
        f"app/services/mcp/client.py:{lineno} -> {mod}"
        for lineno, mod in _imported_modules(client_path)
        if any(mod == prefix or mod.startswith(f"{prefix}.") for prefix in client_forbidden)
    ]
    assert not client_hits, "app/services/mcp/client.py 必须保持零数据库与零上层运行耦合:\n" + "\n".join(client_hits)
    model_violations: list[str] = []
    for path in sorted(APP_ROOT.rglob("*.py")):
        rel = path.relative_to(APP_ROOT.parent)
        parts = rel.parts
        if len(parts) >= 3 and parts[1] == "models":
            continue
        if len(parts) >= 4 and parts[1] == "services" and parts[2] == "mcp":
            continue
        for lineno, module_name in _imported_modules(path):
            if module_name == "app.models.mcp" or module_name.startswith("app.models.mcp."):
                model_violations.append(f"{rel}:{lineno} -> {module_name}")
    assert not model_violations, "app.models.mcp 仅允许在 app/services/mcp/ 内部访问:\n" + "\n".join(model_violations)


def test_skills_stays_pure_and_encapsulated() -> None:
    skills_dir = APP_ROOT / "services" / "skills"
    subdirs = [p.name for p in skills_dir.iterdir() if p.is_dir() and p.name != "__pycache__"]
    assert not subdirs, f"app/services/skills/ 禁止子目录: {subdirs}"
    files = {p.name for p in skills_dir.glob("*.py")}
    expected = {"__init__.py", "package.py", "registry.py", "bindings.py", "tool_source.py"}
    assert files == expected, f"app/services/skills/ 仅允许 4 个领域模块: {files ^ expected}"
    _assert_no_forbidden_imports(
        skills_dir,
        (
            "app.services.harness",
            "app.services.sessions",
            "app.services.orchestration",
            "app.services.agents",
            "app.services.mcp",
            "app.services.spaces",
            "app.models.space",
            "app.services.projects",
            "app.models.project",
            "app.services.worker",
        ),
    )
    package_path = skills_dir / "package.py"
    package_forbidden = ("sqlalchemy", "app.models", "app.services")
    package_hits = [
        f"app/services/skills/package.py:{lineno} -> {mod}"
        for lineno, mod in _imported_modules(package_path)
        if any(mod == prefix or mod.startswith(f"{prefix}.") for prefix in package_forbidden)
    ]
    assert not package_hits, "app/services/skills/package.py 必须保持零数据库与零跨服务依赖:\n" + "\n".join(package_hits)
    model_violations: list[str] = []
    for path in sorted(APP_ROOT.rglob("*.py")):
        rel = path.relative_to(APP_ROOT.parent)
        parts = rel.parts
        if len(parts) >= 3 and parts[1] == "models":
            continue
        if len(parts) >= 4 and parts[1] == "services" and parts[2] == "skills":
            continue
        for lineno, module_name in _imported_modules(path):
            if module_name == "app.models.skill" or module_name.startswith("app.models.skill."):
                model_violations.append(f"{rel}:{lineno} -> {module_name}")
    assert not model_violations, "app.models.skill 仅允许在 app/services/skills/ 内部访问:\n" + "\n".join(model_violations)


def test_harness_stays_pure_and_decoupled() -> None:
    harness_dir = APP_ROOT / "services" / "harness"
    subdirs = [p.name for p in harness_dir.iterdir() if p.is_dir() and p.name != "__pycache__"]
    assert not subdirs, f"app/services/harness/ 禁止子目录: {subdirs}"
    _assert_empty_init(harness_dir / "__init__.py")
    files = {p.name for p in harness_dir.glob("*.py")}
    expected = {
        "__init__.py",
        "prompts.py",
        "state.py",
        "decisions.py",
        "context.py",
        "driver.py",
    }
    assert files == expected, f"app/services/harness/ 仅允许 5 个纯推理内核模块: {files ^ expected}"

    pure_forbidden = (
        "sqlalchemy",
        "app.db",
        "app.models",
    )
    pure_violations: list[str] = []
    for mod_path in sorted(harness_dir.glob("*.py")):
        if mod_path.name == "__init__.py":
            continue
        for lineno, mod_name in _imported_modules(mod_path):
            if any(mod_name == prefix or mod_name.startswith(f"{prefix}.") for prefix in pure_forbidden):
                pure_violations.append(f"app/services/harness/{mod_path.name}:{lineno} -> {mod_name}")
            elif mod_name.startswith("app.services.") and not mod_name.startswith("app.services.harness."):
                pure_violations.append(f"app/services/harness/{mod_path.name}:{lineno} -> {mod_name}")
    assert not pure_violations, "Harness 纯推理模块禁止导入 DB/ORM 或任何其他 app.services 域:\n" + "\n".join(pure_violations)


def test_foundation_service_domains_never_depend_upward() -> None:
    services_dir = APP_ROOT / "services"
    auth_forbidden = tuple(f"app.services.{p.name}" for p in sorted(services_dir.iterdir()) if p.is_dir() and p.name not in ("__pycache__", "auth"))
    _assert_no_forbidden_imports(services_dir / "auth", auth_forbidden)
    tenant_model_violations: list[str] = []
    for path in sorted(APP_ROOT.rglob("*.py")):
        rel = path.relative_to(APP_ROOT.parent)
        parts = rel.parts
        if len(parts) >= 3 and parts[1] == "models":
            continue
        if len(parts) >= 4 and parts[1] == "services" and parts[2] == "auth":
            continue
        if rel == Path("app/core/security.py"):
            continue
        for lineno, module_name in _imported_modules(path):
            if module_name in ("app.models.tenant", "app.models.governance") or module_name.startswith(("app.models.tenant.", "app.models.governance.")):
                tenant_model_violations.append(f"{rel}:{lineno} -> {module_name}")
    assert not tenant_model_violations, "app.models.tenant / app.models.governance 仅允许在 app/services/auth/ 与 app/models/ 内部访问:\n" + "\n".join(
        tenant_model_violations
    )
    _assert_no_forbidden_imports(
        services_dir / "providers",
        (
            "app.services.runtime",
            "app.services.harness",
            "app.services.worker",
            "app.services.sessions",
            "app.services.agents",
            "app.services.orchestration",
            "app.services.mcp",
            "app.services.tools",
            "app.services.skills",
            "app.services.artifacts",
            "app.services.sandbox",
            "app.services.spaces",
            "app.models.space",
            "app.services.projects",
            "app.models.project",
        ),
    )
    _assert_no_forbidden_imports(
        services_dir / "sandbox",
        (
            "app.services.auth",
            "app.services.providers",
            "app.services.runtime",
            "app.services.harness",
            "app.services.worker",
            "app.services.sessions",
            "app.services.agents",
            "app.services.orchestration",
            "app.services.mcp",
            "app.services.tools",
            "app.services.skills",
            "app.services.spaces",
            "app.models.space",
            "app.services.projects",
            "app.models.project",
        ),
    )
    _assert_no_forbidden_imports(
        services_dir / "artifacts",
        (
            "app.services.agents",
            "app.services.providers",
            "app.services.sandbox",
            "app.services.harness",
            "app.services.worker",
            "app.services.sessions",
            "app.services.orchestration",
            "app.models.orchestration",
            "app.services.mcp",
            "app.services.tools",
            "app.services.skills",
            "app.services.spaces",
            "app.models.space",
            "app.services.projects",
            "app.models.project",
        ),
    )


def test_sessions_stays_pure_and_encapsulated() -> None:
    sessions_dir = APP_ROOT / "services" / "sessions"
    subdirs = [p.name for p in sessions_dir.iterdir() if p.is_dir() and p.name != "__pycache__"]
    assert not subdirs, f"app/services/sessions/ 禁止子目录: {subdirs}"
    files = {p.name for p in sessions_dir.glob("*.py")}
    expected = {
        "__init__.py",
        "service.py",
        "execution.py",
        "protocol.py",
        "delegation.py",
        "inbox.py",
        "blackboard.py",
        "subagent_tools.py",
    }
    assert files == expected, f"app/services/sessions/ 仅允许 8 个领域模块: {files ^ expected}"
    _assert_no_forbidden_imports(
        sessions_dir,
        ("app.services.orchestration", "app.models.orchestration", "app.models.workflow", "app.services.worker", "app.services.spaces", "app.models.space"),
    )
    model_violations: list[str] = []
    for path in sorted(APP_ROOT.rglob("*.py")):
        rel = path.relative_to(APP_ROOT.parent)
        parts = rel.parts
        if len(parts) >= 3 and parts[1] == "models":
            continue
        if len(parts) >= 4 and parts[1] == "services" and parts[2] == "sessions":
            continue
        for lineno, module_name in _imported_modules(path):
            if module_name == "app.models.session" or module_name.startswith("app.models.session."):
                model_violations.append(f"{rel}:{lineno} -> {module_name}")
    assert not model_violations, "app.models.session 仅允许在 app/services/sessions/ 内部访问:\n" + "\n".join(model_violations)


def test_artifacts_stays_pure_and_encapsulated() -> None:
    artifacts_dir = APP_ROOT / "services" / "artifacts"
    subdirs = [p.name for p in artifacts_dir.iterdir() if p.is_dir() and p.name != "__pycache__"]
    assert not subdirs, f"app/services/artifacts/ 禁止子目录: {subdirs}"
    _assert_empty_init(artifacts_dir / "__init__.py")
    files = {p.name for p in artifacts_dir.glob("*.py")}
    expected = {"__init__.py", "blob.py", "codecs.py", "derived.py", "access.py", "store.py", "context.py"}
    assert files == expected, f"app/services/artifacts/ 仅允许 6 个平铺领域模块: {files ^ expected}"

    for pure_leaf in ("blob.py", "codecs.py"):
        leaf_path = artifacts_dir / pure_leaf
        leaf_forbidden = ("sqlalchemy", "app.models", "app.services")
        leaf_hits = [
            f"app/services/artifacts/{pure_leaf}:{lineno} -> {mod}"
            for lineno, mod in _imported_modules(leaf_path)
            if any(mod == prefix or mod.startswith(f"{prefix}.") for prefix in leaf_forbidden)
        ]
        assert not leaf_hits, f"app/services/artifacts/{pure_leaf} 必须保持零数据库与零跨服务依赖:\n" + "\n".join(leaf_hits)

    derived_path = artifacts_dir / "derived.py"
    derived_hits = [
        f"app/services/artifacts/derived.py:{lineno} -> {mod}"
        for lineno, mod in _imported_modules(derived_path)
        if mod == "sqlalchemy"
        or mod.startswith("sqlalchemy.")
        or mod == "app.models"
        or mod.startswith("app.models.")
        or (mod.startswith("app.services.") and mod not in ("app.services.artifacts.blob", "app.services.artifacts.codecs"))
    ]
    assert not derived_hits, "app/services/artifacts/derived.py 仅允许依赖 blob/codecs 且禁止依赖数据库:\n" + "\n".join(derived_hits)

    model_violations: list[str] = []
    for path in sorted(APP_ROOT.rglob("*.py")):
        rel = path.relative_to(APP_ROOT.parent)
        parts = rel.parts
        if len(parts) >= 3 and parts[1] == "models":
            continue
        if len(parts) >= 4 and parts[1] == "services" and parts[2] == "artifacts":
            continue
        for lineno, module_name in _imported_modules(path):
            if module_name == "app.models.artifact" or module_name.startswith("app.models.artifact."):
                model_violations.append(f"{rel}:{lineno} -> {module_name}")
    assert not model_violations, "app.models.artifact 仅允许在 app/services/artifacts/ 与 app/models/ 内部访问:\n" + "\n".join(model_violations)


def test_agents_stays_pure_and_encapsulated() -> None:
    agents_dir = APP_ROOT / "services" / "agents"
    subdirs = [p.name for p in agents_dir.iterdir() if p.is_dir() and p.name != "__pycache__"]
    assert not subdirs, f"app/services/agents/ 禁止子目录: {subdirs}"
    _assert_empty_init(agents_dir / "__init__.py")
    files = {p.name for p in agents_dir.glob("*.py")}
    expected = {
        "__init__.py",
        "service.py",
    }
    assert files == expected, f"app/services/agents/ 仅允许单文件 service.py 领域模块: {files ^ expected}"

    router_hits: list[str] = []
    for router_name in ("agents.py",):
        router_path = APP_ROOT / "api" / "v2" / router_name
        tree = ast.parse(router_path.read_text(encoding="utf-8"), filename=str(router_path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    mod = alias.name
                    if mod == "sqlalchemy" or mod.startswith("sqlalchemy.") or mod == "app.models.agent" or mod.startswith("app.models.agent."):
                        router_hits.append(f"app/api/v2/{router_name}:{node.lineno} -> {mod}")
            elif isinstance(node, ast.ImportFrom) and node.module:
                mod = node.module
                if mod == "sqlalchemy.ext.asyncio":
                    disallowed = [a.name for a in node.names if a.name != "AsyncSession"]
                    if disallowed:
                        router_hits.append(f"app/api/v2/{router_name}:{node.lineno} -> {mod}.{','.join(disallowed)}")
                elif mod == "sqlalchemy" or mod.startswith("sqlalchemy."):
                    router_hits.append(f"app/api/v2/{router_name}:{node.lineno} -> {mod}")
                elif mod == "app.models.agent" or mod.startswith("app.models.agent."):
                    router_hits.append(f"app/api/v2/{router_name}:{node.lineno} -> {mod}")
    assert not router_hits, "agents 薄路由禁止直接依赖 SQLAlchemy（除 AsyncSession）或 app.models.agent:\n" + "\n".join(router_hits)


def test_automations_stays_pure_and_encapsulated() -> None:
    auto_dir = APP_ROOT / "services" / "automations"
    subdirs = [p.name for p in auto_dir.iterdir() if p.is_dir() and p.name != "__pycache__"]
    assert not subdirs, f"app/services/automations/ 禁止子目录: {subdirs}"
    _assert_empty_init(auto_dir / "__init__.py")
    files = {p.name for p in auto_dir.glob("*.py")}
    expected = {"__init__.py", "spec.py", "service.py", "dispatcher.py", "tool_source.py"}
    assert files == expected, f"app/services/automations/ 仅允许 4 个平铺领域模块: {files ^ expected}"
    _assert_no_forbidden_imports(
        auto_dir,
        ("app.services.worker", "app.services.harness", "app.services.spaces", "app.models.space"),
    )

    spec_path = auto_dir / "spec.py"
    spec_forbidden = ("sqlalchemy", "app.models", "app.services")
    spec_hits = [
        f"app/services/automations/spec.py:{lineno} -> {mod}"
        for lineno, mod in _imported_modules(spec_path)
        if any(mod == prefix or mod.startswith(f"{prefix}.") for prefix in spec_forbidden)
    ]
    assert not spec_hits, "app/services/automations/spec.py 必须保持零数据库与零跨服务依赖:\n" + "\n".join(spec_hits)

    model_violations: list[str] = []
    for path in sorted(APP_ROOT.rglob("*.py")):
        rel = path.relative_to(APP_ROOT.parent)
        parts = rel.parts
        if len(parts) >= 3 and parts[1] == "models":
            continue
        if len(parts) >= 4 and parts[1] == "services" and parts[2] == "automations":
            continue
        for lineno, module_name in _imported_modules(path):
            if module_name == "app.models.automation" or module_name.startswith("app.models.automation."):
                model_violations.append(f"{rel}:{lineno} -> {module_name}")
    assert not model_violations, "app.models.automation 仅允许在 app/services/automations/ 与 app/models/ 内部访问:\n" + "\n".join(model_violations)


def test_spaces_stays_pure_and_encapsulated() -> None:
    spaces_dir = APP_ROOT / "services" / "spaces"
    subdirs = [p.name for p in spaces_dir.iterdir() if p.is_dir() and p.name != "__pycache__"]
    assert not subdirs, f"app/services/spaces/ 禁止子目录: {subdirs}"
    _assert_empty_init(spaces_dir / "__init__.py")
    files = {p.name for p in spaces_dir.glob("*.py")}
    expected = {
        "__init__.py",
        "service.py",
        "timeline.py",
        "files.py",
        "hooks.py",
        "automations.py",
        "streaming.py",
        "router.py",
        "blackboard.py",
        "routing_executor.py",
    }
    assert files == expected, f"app/services/spaces/ 仅允许 9 个平铺领域模块: {files ^ expected}"
    _assert_no_forbidden_imports(
        spaces_dir,
        (
            "app.services.harness",
            "app.services.sandbox",
            "app.services.worker",
            "app.services.projects",
            "app.models.session",
            "app.models.automation",
            "app.models.project",
            "app.models.artifact",
        ),
    )

    model_violations: list[str] = []
    for path in sorted(APP_ROOT.rglob("*.py")):
        rel = path.relative_to(APP_ROOT.parent)
        parts = rel.parts
        if len(parts) >= 3 and parts[1] == "models":
            continue
        if len(parts) >= 4 and parts[1] == "services" and parts[2] == "spaces":
            continue
        for lineno, module_name in _imported_modules(path):
            if module_name == "app.models.space" or module_name.startswith("app.models.space."):
                model_violations.append(f"{rel}:{lineno} -> {module_name}")
    assert not model_violations, "app.models.space 仅允许在 app/services/spaces/ 与 app/models/ 内部访问:\n" + "\n".join(model_violations)

    # 单一真相源约束：协作空间域内仅允许 timeline.py（launch_space_task_run）直接调用 create_run
    create_run_violations: list[str] = []
    for path in sorted(spaces_dir.glob("*.py")):
        if path.name == "timeline.py":
            continue
        rel = path.relative_to(APP_ROOT.parent)
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and any(alias.name == "create_run" for alias in node.names):
                create_run_violations.append(f"{rel}:{node.lineno} imports create_run")
            elif isinstance(node, ast.Call):
                func = node.func
                if (isinstance(func, ast.Name) and func.id == "create_run") or (isinstance(func, ast.Attribute) and func.attr == "create_run"):
                    create_run_violations.append(f"{rel}:{node.lineno} calls create_run")
    assert not create_run_violations, (
        "app/services/spaces/ 内仅允许 timeline.py 的 launch_space_task_run 调用 create_run，"
        "禁止复制平行空间任务建 Run 实现:\n" + "\n".join(create_run_violations)
    )


def test_projects_stays_pure_and_encapsulated() -> None:
    projects_dir = APP_ROOT / "services" / "projects"
    subdirs = [p.name for p in projects_dir.iterdir() if p.is_dir() and p.name != "__pycache__"]
    assert not subdirs, f"app/services/projects/ 禁止子目录: {subdirs}"
    _assert_empty_init(projects_dir / "__init__.py")
    files = {p.name for p in projects_dir.glob("*.py")}
    expected = {"__init__.py", "service.py", "files.py", "tool_source.py", "hooks.py"}
    assert files == expected, f"app/services/projects/ 仅允许 4 个平铺领域模块: {files ^ expected}"
    _assert_no_forbidden_imports(
        projects_dir,
        (
            "app.services.worker",
            "app.services.harness",
            "app.services.sessions",
            "app.services.automations",
            "app.services.spaces",
            "app.models.session",
            "app.models.automation",
            "app.models.artifact",
            "app.models.space",
        ),
    )

    model_violations: list[str] = []
    for path in sorted(APP_ROOT.rglob("*.py")):
        rel = path.relative_to(APP_ROOT.parent)
        parts = rel.parts
        if len(parts) >= 3 and parts[1] == "models":
            continue
        if len(parts) >= 4 and parts[1] == "services" and parts[2] == "projects":
            continue
        for lineno, module_name in _imported_modules(path):
            if module_name == "app.models.project" or module_name.startswith("app.models.project."):
                model_violations.append(f"{rel}:{lineno} -> {module_name}")
    assert not model_violations, "app.models.project 仅允许在 app/services/projects/ 与 app/models/ 内部访问:\n" + "\n".join(model_violations)


def test_memory_stays_pure_and_encapsulated() -> None:
    memory_dir = APP_ROOT / "services" / "memory"
    subdirs = [p.name for p in memory_dir.iterdir() if p.is_dir() and p.name != "__pycache__"]
    assert not subdirs, f"app/services/memory/ 禁止子目录: {subdirs}"
    _assert_empty_init(memory_dir / "__init__.py")
    files = {p.name for p in memory_dir.glob("*.py")}
    expected = {
        "__init__.py",
        "protocols.py",
        "store_pg.py",
        "policy.py",
        "recall.py",
        "jobs.py",
        "service.py",
        "index_pg.py",
        "extractor.py",
        "hooks.py",
        "tool_source.py",
    }
    assert files == expected, f"app/services/memory/ 仅允许 10 个平铺领域模块: {files ^ expected}"
    _assert_no_forbidden_imports(
        memory_dir,
        (
            "app.services.worker",
            "app.services.sessions",
            "app.services.automations",
            "app.services.sandbox",
            "app.services.mcp",
            "app.services.skills",
            "app.services.artifacts",
            "app.models.session",
            "app.models.space",
            "app.models.project",
            "app.models.automation",
            "app.models.artifact",
        ),
    )

    protocols_path = memory_dir / "protocols.py"
    protocols_forbidden = ("sqlalchemy", "app.models", "app.services")
    protocols_hits = [
        f"app/services/memory/protocols.py:{lineno} -> {mod}"
        for lineno, mod in _imported_modules(protocols_path)
        if any(mod == prefix or mod.startswith(f"{prefix}.") for prefix in protocols_forbidden)
    ]
    assert not protocols_hits, "app/services/memory/protocols.py 必须保持零数据库与零跨服务依赖:\n" + "\n".join(protocols_hits)

    model_violations: list[str] = []
    for path in sorted(APP_ROOT.rglob("*.py")):
        rel = path.relative_to(APP_ROOT.parent)
        parts = rel.parts
        if len(parts) >= 3 and parts[1] == "models":
            continue
        if len(parts) >= 4 and parts[1] == "services" and parts[2] == "memory":
            continue
        for lineno, module_name in _imported_modules(path):
            if module_name == "app.models.memory" or module_name.startswith("app.models.memory."):
                model_violations.append(f"{rel}:{lineno} -> {module_name}")
    assert not model_violations, "app.models.memory 仅允许在 app/services/memory/ 与 app/models/ 内部访问:\n" + "\n".join(model_violations)


def test_base_config_and_app_settings_defaults_match() -> None:
    from_cfg = BaseConfig(_env_file=()).to_app_settings()
    from_dc = AppSettings()
    drifts: list[str] = []
    for top in dataclass_fields(AppSettings):
        cfg_sub = getattr(from_cfg, top.name)
        dc_sub = getattr(from_dc, top.name)
        for field_info in dataclass_fields(cfg_sub):
            cfg_val = getattr(cfg_sub, field_info.name)
            dc_val = getattr(dc_sub, field_info.name)
            if cfg_val != dc_val:
                drifts.append(f"{top.name}.{field_info.name}: BaseConfig={cfg_val!r} != AppSettings={dc_val!r}")
    assert not drifts, "BaseConfig 与 AppSettings 默认值发生漂移:\n" + "\n".join(drifts)


def test_markdown_pointers_and_domain_lists_stay_valid() -> None:
    md_files = (
        [REPO_ROOT / "README.md", REPO_ROOT / "CONTRIBUTING.md"] + sorted((REPO_ROOT / "docs").glob("*.md")) + sorted((REPO_ROOT / "docs" / "adr").glob("*.md"))
    )

    def slugify(heading: str) -> str:
        s = re.sub(r"[`*_~]", "", heading.strip().lower())
        s = re.sub(r"[^\w\u4e00-\u9fff\s-]", "", s)
        return re.sub(r"\s+", "-", s)

    anchors_by_file: dict[Path, set[str]] = {}
    for md in md_files:
        txt = md.read_text(encoding="utf-8")
        ancs = {slugify(m.group(1)) for m in re.finditer(r"^#{1,6}\s+(.+)$", txt, re.M)}
        ancs.update(m.group(1).strip().lower() for m in re.finditer(r"""<a\s+id=["']([^"']+)["']""", txt))
        anchors_by_file[md.resolve()] = ancs

    link_re = re.compile(r"\[[^\]]+\]\(([^)]+)\)")
    path_re = re.compile(r"`((?:app|docker|tests|sandbox|migrations)/[A-Za-z0-9_./-]+)`")
    test_re = re.compile(r"`((?:[a-z0-9_]+/)?test_[a-zA-Z0-9_]+\.py)`")
    violations: list[str] = []

    for md in md_files:
        rel = md.relative_to(REPO_ROOT)
        raw = md.read_text(encoding="utf-8")
        for m in link_re.finditer(raw):
            href = m.group(1).strip()
            if href.startswith(("http://", "https://", "mailto:")):
                continue
            fpart, apart = href.split("#", 1) if "#" in href else (href, "")
            tgt = (md.parent / fpart).resolve() if fpart else md.resolve()
            if not tgt.exists():
                violations.append(f"{rel}: 死文件链接 -> {href}")
                continue
            if apart and tgt in anchors_by_file and apart.lower() not in anchors_by_file[tgt]:
                violations.append(f"{rel}: 死标题锚点 -> {href}")
        for m in path_re.finditer(raw):
            cand = m.group(1).rstrip("/.,;:")
            if any(ch in cand for ch in "*<{"):
                continue
            if not (REPO_ROOT / cand).exists() and not (REPO_ROOT / (cand + ".py")).exists():
                violations.append(f"{rel}: 不存在的源码路径 -> {cand}")
        for m in test_re.finditer(raw):
            tf = m.group(1)
            if tf.startswith("tests/"):
                continue
            if not (REPO_ROOT / "tests" / tf).exists():
                violations.append(f"{rel}: 不存在的测试文件 -> {tf}")

    for doc_rel in ("CONTRIBUTING.md", "docs/architecture.md"):
        doc_text = (REPO_ROOT / doc_rel).read_text(encoding="utf-8")
        for retired in ("knowledge", "runs"):
            if f"`{retired}`" in doc_text:
                violations.append(f"{doc_rel}: 引用了已退役业务域 `{retired}`")
        for dead_ref in ("app/services/runs", "app/assembly.py"):
            if dead_ref in doc_text:
                violations.append(f"{doc_rel}: 引用了已退役路径 `{dead_ref}`")
    assert not violations, "文档指针或业务域真相源校验失败:\n" + "\n".join(violations)


def test_all_plugin_register_entrypoints_are_frozen_after_startup() -> None:
    """AST + 运行期双保险：全仓所有插件注册入口必须经 app/core/registry.py 单源基座登记并在启动冻结后拒绝修改。"""
    from app.core.registry import (
        FROZEN_REGISTRY_ERROR,
        PluginRegistry,
        PluginSlot,
        freeze_plugin_registries,
        is_plugin_registries_frozen,
        list_plugin_containers,
        unfreeze_plugin_registries,
    )

    # 1. 禁止任何模块在 app/core/registry.py 之外手写 _..._FROZEN 局部冻结样板
    handwritten_frozen: list[str] = []
    for path in sorted(APP_ROOT.rglob("*.py")):
        rel = path.relative_to(REPO_ROOT)
        if rel == Path("app/core/registry.py"):
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in tree.body:
            if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) and node.target.id.endswith("_FROZEN"):
                handwritten_frozen.append(f"{rel}:{node.lineno} -> {node.target.id}")
            elif isinstance(node, ast.Assign):
                for target in node.targets:
                    if isinstance(target, ast.Name) and target.id.endswith("_FROZEN"):
                        handwritten_frozen.append(f"{rel}:{node.lineno} -> {target.id}")
    assert not handwritten_frozen, "禁止在 app/core/registry.py 之外手写局部 _FROZEN 标志:\n" + "\n".join(handwritten_frozen)

    # 2. 扫描全仓所有 def register_* 与配置型 def set_* / configure_* 函数：禁止绕过 PluginRegistry / PluginSlot 直接写裸全局容器或 global 槽位
    non_plugin_register_fns = {
        "register_exception_handlers",
        "register_worker",
        "register_wait_dependencies",
        "register_run_sources_for_extraction",
        "register_space_message_for_extraction",
        "set_user_password",
        "configure_telemetry",
    }
    bare_mutations: list[str] = []
    discovered_register_modules: set[str] = set()
    for path in sorted(APP_ROOT.rglob("*.py")):
        rel = path.relative_to(REPO_ROOT)
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        mod_name = "app." + ".".join(path.relative_to(APP_ROOT).with_suffix("").parts)
        for node in tree.body:
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            is_plugin_mutator = node.name.startswith("register_") or (rel.parts[:2] == ("app", "services") and node.name.startswith(("set_", "configure_")))
            if not is_plugin_mutator or node.name in non_plugin_register_fns:
                continue
            discovered_register_modules.add(mod_name)
            for sub in ast.walk(node):
                if isinstance(sub, ast.Global):
                    bare_mutations.append(f"{rel}:{sub.lineno} {node.name} 使用 global 修改裸槽位 {sub.names}")
                elif isinstance(sub, ast.Subscript) and isinstance(sub.ctx, ast.Store):
                    bare_mutations.append(f"{rel}:{sub.lineno} {node.name} 直接下标写入裸全局字典")
    assert not bare_mutations, "发现绕过 app/core/registry.py 的裸可变全局注册表:\n" + "\n".join(bare_mutations)
    assert len(discovered_register_modules) >= 20, f"扫描到的 register_* 模块数量过少: {len(discovered_register_modules)}"

    # 导入所有包含 register_* 的模块以确保全部 PluginRegistry / PluginSlot 已登记到唯一目录
    for mod_name in sorted(discovered_register_modules):
        importlib.import_module(mod_name)

    containers = list_plugin_containers()
    assert len(containers) >= 40, f"全局唯一目录登记的插件容器数量过少: {len(containers)}"
    for required_container in (
        "agents.service.agent_deleted_listeners",
        "automations.tool_source.space_automation_tool_bridge",
        "automations.service.space_automation_context_lookup",
        "artifacts.codecs.document_ocr_hook",
        "providers.auth.custom_hmac_signers",
        "providers.catalog.invalidation_broadcaster",
        "providers.gateway.authority_sessions",
        "core.lifespan.startup_hooks",
        "runtime.contracts.run_state_listeners",
        "runtime.interrupts.handlers",
        "auth.authorization.run_execution_fact_providers",
        "auth.approvals.policy_stores",
        "tools.bindings.tool_sources",
        "sandbox.lifecycle.skill_mount_loader",
        "sandbox.workspace.skill_authority_loader",
        "core.execution.action_budget_authority",
        "core.execution.run_event_sink",
        "core.execution.run_task_list_store",
        "core.execution.system_run_cancel_port",
        "projects.hooks.max_input_bytes",
        "spaces.hooks.max_input_bytes",
        "sessions.delegation.max_parallel_subagents",
        "sessions.delegation.artifact_settings",
        "memory.service.runtime",
    ):
        assert required_container in containers, f"缺少关键单源插件容器登记: {required_container}"

    # 3. 冻结后所有已登记容器与代表性高频/历史漏冻入口（含带配置副作用的插件入口）均必须先拦截再抛 RuntimeError，不得产生任何半途修改
    from app.services.agents.service import register_agent_deleted_listener, unregister_agent_deleted_listener
    from app.services.automations.tool_source import register_space_automation_tool_bridge
    from app.services.memory.hooks import register_memory_plugins
    from app.services.memory.service import configure_memory_runtime, memory_runtime_or_none
    from app.services.projects.hooks import get_project_max_input_bytes, register_project_plugins, set_project_max_input_bytes
    from app.services.sessions.delegation import get_max_parallel_subagents, set_max_parallel_subagents
    from app.services.spaces.hooks import get_space_max_input_bytes, register_space_plugins, set_space_max_input_bytes

    was_frozen = is_plugin_registries_frozen()
    before_project_max = get_project_max_input_bytes()
    before_space_max = get_space_max_input_bytes()
    before_parallel_sub = get_max_parallel_subagents()
    before_memory_rt = memory_runtime_or_none()
    try:
        freeze_plugin_registries()
        assert is_plugin_registries_frozen()

        # 验证临时新建容器同样受全局冻结态约束
        reg: PluginRegistry[str, int] = PluginRegistry("__test_ephemeral_registry__")
        slot: PluginSlot[int] = PluginSlot("__test_ephemeral_slot__")
        for fn in (
            lambda: reg.register("k", 1),
            lambda: reg.unregister("k"),
            lambda: reg.clear(),
            lambda: reg.restore({}),
            lambda: slot.set(1),
            lambda: slot.clear(),
            lambda: slot.restore(None),
            lambda: register_agent_deleted_listener("__frozen_probe__", cast(Any, lambda *_a: None)),
            lambda: unregister_agent_deleted_listener("__frozen_probe__"),
            lambda: register_space_automation_tool_bridge(None),
            lambda: register_project_plugins(max_input_bytes=1),
            lambda: set_project_max_input_bytes(1),
            lambda: register_space_plugins(max_input_bytes=1),
            lambda: set_space_max_input_bytes(1),
            lambda: set_max_parallel_subagents(99),
            lambda: configure_memory_runtime(cast(Any, object())),
            lambda: register_memory_plugins(cast(Any, object())),
        ):
            try:
                fn()
            except RuntimeError as exc:
                assert FROZEN_REGISTRY_ERROR in str(exc)
            else:
                raise AssertionError("冻结状态下修改插件注册表未抛出 RuntimeError")
        assert get_project_max_input_bytes() == before_project_max
        assert get_space_max_input_bytes() == before_space_max
        assert get_max_parallel_subagents() == before_parallel_sub
        assert memory_runtime_or_none() is before_memory_rt
    finally:
        if not was_frozen:
            unfreeze_plugin_registries()


def test_schemas_and_models_have_chinese_metadata() -> None:
    violations: list[str] = []
    for path in sorted((APP_ROOT / "schemas").glob("*.py")):
        if path.name == "__init__.py":
            continue
        module = importlib.import_module(f"app.schemas.{path.stem}")
        for cls_name, cls in inspect.getmembers(module, inspect.isclass):
            if cls.__module__ != module.__name__ or not issubclass(cls, BaseModel):
                continue
            for field_name, field_info in cls.model_fields.items():
                if not (field_info.description and str(field_info.description).strip()):
                    violations.append(f"app/schemas/{path.name}::{cls_name}.{field_name} 缺少 description")
                if not field_info.examples:
                    violations.append(f"app/schemas/{path.name}::{cls_name}.{field_name} 缺少 examples")
    for table in sorted(Base.metadata.tables.values(), key=lambda t: t.name):
        if not (table.comment and table.comment.strip()):
            violations.append(f"table {table.name} 缺少表级 comment")
        for column in table.columns:
            if not (column.comment and column.comment.strip()):
                violations.append(f"table {table.name}.{column.name} 缺少列级 comment")
    assert not violations, "Schema 字段元数据或 ORM 表/列注释缺失:\n" + "\n".join(violations)


def test_no_legacy_brand_identifiers_remain() -> None:
    """守卫：全仓受管文本文件中不得残留旧品牌名、旧表前缀或旧环境变量前缀。"""
    import subprocess

    legacy_tokens = (
        "y" + "-point",
        "y" + "_point",
        "y" + "point",
        "Y" + "POINT_",
        "Y" + "P_",
    )
    pattern = re.compile(
        r"(?:(?<![A-Za-z])(?:"
        + "|".join(re.escape(t) for t in legacy_tokens)
        + r")|(?<![A-Za-z0-9_])"
        + "yp"
        + r"[_:.]"
        + r"|(?<![A-Za-z0-9])\.?"
        + "yp"
        + r"-|"
        + "_y"
        + "p_)",
        re.IGNORECASE,
    )
    tracked = subprocess.check_output(["git", "ls-files"], cwd=REPO_ROOT, text=True).splitlines()
    skip_suffixes = {".png", ".jpg", ".jpeg", ".ico", ".gif", ".webp", ".svg", ".js", ".css", ".woff", ".woff2"}
    violations: list[str] = []
    for rel in tracked:
        if rel in {"LICENSE", "uv.lock", "web/pnpm-lock.yaml"} or Path(rel).suffix.lower() in skip_suffixes:
            continue
        p = REPO_ROOT / rel
        if not p.is_file():
            continue
        text = p.read_text(encoding="utf-8")
        for lineno, line in enumerate(text.splitlines(), 1):
            if match := pattern.search(line):
                violations.append(f"{rel}:{lineno} -> {match.group(0)!r}")
    assert not violations, "检测到残留旧品牌标识或前缀:\n" + "\n".join(violations[:50])
