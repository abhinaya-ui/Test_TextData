"""Worker-local model registry and bounded batch execution primitives."""
from __future__ import annotations

import hashlib
from collections import OrderedDict
from dataclasses import dataclass
from threading import RLock
from typing import Any, Callable, Iterable


@dataclass(frozen=True)
class ModelSpec:
    name: str
    version: str
    capabilities: tuple[str, ...]
    languages: tuple[str, ...] = ()
    optional: bool = False
    loader: Callable[[], Any] | None = None
    batch_processor: Callable[[list[dict[str, Any]], Any], list[Any]] | None = None


@dataclass(frozen=True)
class ModelOutput:
    value: Any
    confidence: float | None
    method: str
    model_version: str
    status: str
    error: str | None = None


class ModelRegistry:
    """Registry whose loaders are initialized at most once per worker process."""

    def __init__(self, *, cache_size: int = 4096, max_batch_size: int = 128):
        self.cache_size = max(1, cache_size)
        self.max_batch_size = max(1, max_batch_size)
        self._specs: dict[str, ModelSpec] = {}
        self._loaded: dict[str, Any] = {}
        self._cache: OrderedDict[str, Any] = OrderedDict()
        self._lock = RLock()

    def register(self, spec: ModelSpec) -> None:
        with self._lock:
            self._specs[spec.name] = spec

    def status(self, name: str) -> dict[str, Any]:
        spec = self._specs.get(name)
        if not spec:
            return {"status": "unavailable", "error": "model is not registered"}
        return {"name": spec.name, "version": spec.version,
                "capabilities": list(spec.capabilities), "languages": list(spec.languages),
                "optional": spec.optional,
                "status": "loaded" if name in self._loaded else "registered"}

    def _load(self, spec: ModelSpec) -> tuple[Any, str | None]:
        if spec.name in self._loaded:
            return self._loaded[spec.name], None
        try:
            model = spec.loader() if spec.loader else None
            self._loaded[spec.name] = model
            return model, None
        except Exception as exc:
            return None, f"{type(exc).__name__}: {exc}"

    def _key(self, spec: ModelSpec, item: dict[str, Any]) -> str:
        text = str(item.get("normalized_text") or item.get("raw_text") or "")
        language = str(item.get("document_language") or item.get("language") or "")
        return hashlib.sha256(f"{spec.name}:{spec.version}:{language}:{text}".encode("utf-8")).hexdigest()

    def batch(self, name: str, items: Iterable[dict[str, Any]], fallback: Callable[[dict[str, Any]], Any]) -> list[ModelOutput]:
        spec = self._specs.get(name)
        values = list(items)
        if not spec:
            return [ModelOutput(None, None, "unavailable", "unknown", "unavailable", "model is not registered") for _ in values]
        output: list[ModelOutput] = []
        for start in range(0, len(values), self.max_batch_size):
            batch = values[start:start + self.max_batch_size]
            model, error = self._load(spec)
            if error:
                output.extend(ModelOutput(fallback(item), 0.35, "deterministic_fallback", spec.version,
                                          "fallback", error) for item in batch)
                continue
            try:
                if spec.batch_processor:
                    results = spec.batch_processor(batch, model)
                else:
                    results = [fallback(item) for item in batch]
                output.extend(ModelOutput(result, 0.5, "deterministic_fallback", spec.version,
                                          "fallback" if model is None else "completed")
                               for result in results)
            except Exception as exc:
                output.extend(ModelOutput(fallback(item), 0.35, "deterministic_fallback", spec.version,
                                          "fallback", f"{type(exc).__name__}: {exc}") for item in batch)
        return output

    def cached(self, key: str, creator: Callable[[], Any]) -> Any:
        with self._lock:
            if key in self._cache:
                value = self._cache.pop(key)
                self._cache[key] = value
                return value
            value = creator()
            self._cache[key] = value
            while len(self._cache) > self.cache_size:
                self._cache.popitem(last=False)
            return value


MODEL_REGISTRY = ModelRegistry()

