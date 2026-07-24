"""Minimal name -> class registry so YAML config selects strategies by name."""

from __future__ import annotations


class Registry:
    def __init__(self, kind: str):
        self._kind = kind
        self._classes: dict[str, type] = {}

    def register(self, cls: type) -> type:
        name = getattr(cls, "name", None)
        if not name:
            raise ValueError(f"{cls.__name__} needs a class-level `name` to register")
        if name in self._classes:
            raise ValueError(f"duplicate {self._kind} name: {name}")
        self._classes[name] = cls
        return cls

    def create(self, name: str, **kwargs):
        try:
            cls = self._classes[name]
        except KeyError:
            raise KeyError(f"unknown {self._kind} '{name}'; known: {sorted(self._classes)}") from None
        return cls(**kwargs)

    def names(self) -> list[str]:
        return sorted(self._classes)
