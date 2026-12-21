"""单一真相源插件注册表与槽位冻结基座（零 app.services / app.models 导入）。"""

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
    if _PLUGIN_REGISTRIES_FROZEN:
        raise RuntimeError(FROZEN_REGISTRY_ERROR)


def freeze_plugin_registries() -> None:
    global _PLUGIN_REGISTRIES_FROZEN
    _PLUGIN_REGISTRIES_FROZEN = True


def unfreeze_plugin_registries() -> None:
    global _PLUGIN_REGISTRIES_FROZEN
    _PLUGIN_REGISTRIES_FROZEN = False


def is_plugin_registries_frozen() -> bool:
    return _PLUGIN_REGISTRIES_FROZEN


def list_plugin_containers() -> tuple[str, ...]:
    return tuple(c.name for c in _ALL_PLUGIN_CONTAINERS)


class PluginRegistry(Generic[_K, _V]):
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

    def restore(self, snapshot: Mapping[_K, _V]) -> None:
        assert_plugin_registries_mutable()
        self._data.clear()
        self._data.update(snapshot)

    def get(self, key: _K, default: _V | None = None) -> _V | None:
        return self._data.get(key, default)

    values = lambda self: tuple(self._data.values())  # noqa: E731
    items = lambda self: tuple(self._data.items())  # noqa: E731
    keys = lambda self: tuple(self._data.keys())  # noqa: E731
    snapshot = lambda self: dict(self._data)  # noqa: E731
    capture = lambda self: dict(self._data)  # noqa: E731
    __contains__ = lambda self, key: key in self._data  # noqa: E731
    __len__ = lambda self: len(self._data)  # noqa: E731
    __bool__ = lambda self: bool(self._data)  # noqa: E731
    __getitem__ = lambda self, key: self._data[key]  # noqa: E731

    def __iter__(self) -> Iterator[_K]:
        return iter(tuple(self._data.keys()))


class PluginSlot(Generic[_T]):
    __slots__ = ("_default", "_value", "name")

    def __init__(self, name: str, default: _T | None = None) -> None:
        self.name, self._default, self._value = name, default, default
        _ALL_PLUGIN_CONTAINERS.append(self)

    def set(self, value: _T | None) -> None:
        assert_plugin_registries_mutable()
        self._value = value

    def clear(self) -> None:
        assert_plugin_registries_mutable()
        self._value = self._default

    def restore(self, value: _T | None) -> None:
        assert_plugin_registries_mutable()
        self._value = value

    def get(self) -> _T | None:
        return self._value

    capture = lambda self: self._value  # noqa: E731
    __bool__ = lambda self: self._value is not None  # noqa: E731
