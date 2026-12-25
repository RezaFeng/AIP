# -*- coding: utf-8 -*-
"""进程级静态工具 FunctionSchema 编译缓存。

pydantic_ai 每次构造 Tool / FunctionToolset / Capability 工具时都会重新走
inspect.signature + get_type_hints + Pydantic CoreSchema + GenerateJsonSchema，
单轮对话仅内置工具与 Capability 就要重复编译约 29 次（80–170ms 纯 CPU）。
由于 FunctionSchema 中除 `function` 绑定对象外全部字段仅取决于函数静态签名、
类型注解、文档字符串与生成参数，缓存编译结果并仅用 `dataclasses.replace`
绑定当前调用对象即可把编译开销压至 <1ms，同时保持实例隔离与零状态共享。
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace
import inspect
import types
from typing import Any

_INSTALLED = False


def _cell_holds_type(cell: Any) -> bool:
    try:
        return isinstance(cell.cell_contents, type)
    except ValueError:
        return False


def _build_cache_key(
    function: Any,
    schema_generator: Any,
    tool_name: str | None,
    takes_ctx: bool | None,
    docstring_format: Any,
    require_parameter_descriptions: bool,
    attribute_docstrings: bool,
) -> tuple[Any, ...] | None:
    raw = function.__func__ if inspect.ismethod(function) else function
    if not isinstance(raw, types.FunctionType):
        return None
    if raw.__closure__ and any(_cell_holds_type(c) for c in raw.__closure__):
        return None
    ann = raw.__annotations__
    kwdef = raw.__kwdefaults__
    try:
        ann_key = tuple(sorted(ann.items())) if ann else ()
        kwdef_key = tuple(sorted(kwdef.items())) if kwdef else ()
        key = (
            raw.__code__,
            raw.__name__,
            raw.__doc__,
            ann_key,
            raw.__defaults__,
            kwdef_key,
            schema_generator,
            tool_name,
            takes_ctx,
            docstring_format,
            require_parameter_descriptions,
            attribute_docstrings,
        )
        hash(key)
        return key
    except TypeError:
        return None


def install_function_schema_cache() -> bool:
    """幂等安装 pydantic_ai.function_schema 静态编译缓存。"""
    global _INSTALLED
    if _INSTALLED:
        return False
    from pydantic_ai import _function_schema

    orig = _function_schema.function_schema
    cache_store: dict[tuple[Any, ...], Any] = {}
    max_entries = 512

    def _cached_function_schema(
        function: Callable[..., Any],
        schema_generator: Any,
        *,
        tool_name: str | None = None,
        takes_ctx: bool | None = None,
        docstring_format: Any = "auto",
        require_parameter_descriptions: bool = False,
        attribute_docstrings: bool = True,
    ) -> Any:
        key = _build_cache_key(
            function,
            schema_generator,
            tool_name,
            takes_ctx,
            docstring_format,
            require_parameter_descriptions,
            attribute_docstrings,
        )
        if key is None:
            return orig(
                function,
                schema_generator,
                tool_name=tool_name,
                takes_ctx=takes_ctx,
                docstring_format=docstring_format,
                require_parameter_descriptions=require_parameter_descriptions,
                attribute_docstrings=attribute_docstrings,
            )
        cached = cache_store.get(key)
        if cached is None:
            compiled = orig(
                function,
                schema_generator,
                tool_name=tool_name,
                takes_ctx=takes_ctx,
                docstring_format=docstring_format,
                require_parameter_descriptions=require_parameter_descriptions,
                attribute_docstrings=attribute_docstrings,
            )
            if len(cache_store) >= max_entries:
                cache_store.pop(next(iter(cache_store)))
            # 清理模板中的具体绑定实例引用，避免长期持有某个 Run/Toolset 实例导致内存驻留
            template_fn = function.__func__ if inspect.ismethod(function) else function
            cache_store[key] = replace(compiled, function=template_fn)
            return compiled
        return replace(cached, function=function)

    setattr(_function_schema, "function_schema", _cached_function_schema)
    _INSTALLED = True
    return True
