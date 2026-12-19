# -*- coding: utf-8 -*-
"""单一真相源插件注册表与槽位冻结基座（纯标准库基础设施，零 app.services / app.models 导入）。

所有跨业务域插件注册表与可变回调槽位均须通过 `PluginRegistry` 或 `PluginSlot` 声明，
实例化时自动登记到进程级唯一目录 `_ALL_PLUGIN_CONTAINERS`，由 `freeze_plugin_registries()`
统一冻结；冻结后任何注册、注销、替换、清空、恢复操作一律直接抛出 `RuntimeError`。
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from typing import Any, Generic, TypeVar

_K = TypeVar("_K")
_V = TypeVar("_V")
_T = TypeVar("_T")

FROZEN_REGISTRY_ERROR = "插件注册表已冻结，禁止在启动装配完成后修改"

_ALL_PLUGIN_CONTAINERS: list[PluginRegistry[Any, Any] | PluginSlot[Any]] = []
_PLUGIN_REGISTRIES_FROZEN: bool = False


def assert_plugin_registries_mutable() -> None:
    """校验全局插件注册表是否仍处于启动装配可写态，冻结后直接拒绝任何变更。"""
    if _PLUGIN_REGISTRIES_FROZEN:
        raise RuntimeError(FROZEN_REGISTRY_ERROR)


def freeze_plugin_registries() -> None:
    """统一冻结进程内全部通过 `PluginRegistry` / `PluginSlot` 登记的插件容器。"""
    global _PLUGIN_REGISTRIES_FROZEN
    _PLUGIN_REGISTRIES_FROZEN = True


def unfreeze_plugin_registries() -> None:
    """统一解冻进程内全部插件容器（仅供受控测试夹具打桩与重置使用）。"""
    global _PLUGIN_REGISTRIES_FROZEN
    _PLUGIN_REGISTRIES_FROZEN = False


def is_plugin_registries_frozen() -> bool:
    """返回全局插件注册表是否处于冻结态。"""
    return _PLUGIN_REGISTRIES_FROZEN


def list_plugin_containers() -> tuple[str, ...]:
    """返回进程内已自动登记的全部插件容器唯一名称列表。"""
    return tuple(container.name for container in _ALL_PLUGIN_CONTAINERS)


class PluginRegistry(Generic[_K, _V]):
    """泛型键值插件注册表：实例化时自动加入全局目录，受统一冻结态硬约束保护。"""

    __slots__ = ("_data", "name")

    def __init__(self, name: str, initial: Mapping[_K, _V] | None = None) -> None:
        self.name = name
        self._data: dict[_K, _V] = dict(initial) if initial is not None else {}
        _ALL_PLUGIN_CONTAINERS.append(self)

    def register(self, key: _K, value: _V) -> None:
        assert_plugin_registries_mutable()
        self._data[key] = value

    def unregister(self, key: _K) -> _V | None:
        assert_plugin_registries_mutable()
        return self._data.pop(key, None)

    def clear(self) -> None:
        assert_plugin_registries_mutable()
        self._data.clear()

    def get(self, key: _K, default: _V | None = None) -> _V | None:
        return self._data.get(key, default)

    def values(self) -> tuple[_V, ...]:
        return tuple(self._data.values())

    def items(self) -> tuple[tuple[_K, _V], ...]:
        return tuple(self._data.items())

    def keys(self) -> tuple[_K, ...]:
        return tuple(self._data.keys())

    def snapshot(self) -> dict[_K, _V]:
        return dict(self._data)

    def capture(self) -> dict[_K, _V]:
        return dict(self._data)

    def restore(self, snapshot: Mapping[_K, _V]) -> None:
        assert_plugin_registries_mutable()
        self._data.clear()
        self._data.update(snapshot)

    def __contains__(self, key: object) -> bool:
        return key in self._data

    def __len__(self) -> int:
        return len(self._data)

    def __bool__(self) -> bool:
        return bool(self._data)

    def __getitem__(self, key: _K) -> _V:
        return self._data[key]

    def __iter__(self) -> Iterator[_K]:
        return iter(tuple(self._data.keys()))


class PluginSlot(Generic[_T]):
    """单槽位插件容器：封装标量钩子/桥接器，实例化时自动加入全局目录并受统一冻结保护。"""

    __slots__ = ("_default", "_value", "name")

    def __init__(self, name: str, default: _T | None = None) -> None:
        self.name = name
        self._default: _T | None = default
        self._value: _T | None = default
        _ALL_PLUGIN_CONTAINERS.append(self)

    def set(self, value: _T | None) -> None:
        assert_plugin_registries_mutable()
        self._value = value

    def get(self) -> _T | None:
        return self._value

    def clear(self) -> None:
        assert_plugin_registries_mutable()
        self._value = self._default

    def capture(self) -> _T | None:
        return self._value

    def restore(self, value: _T | None) -> None:
        assert_plugin_registries_mutable()
        self._value = value

    def __bool__(self) -> bool:
        return self._value is not None
