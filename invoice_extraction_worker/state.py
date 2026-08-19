from __future__ import annotations

import json
import threading
from pathlib import Path
from typing import Any


class ProcessingState:
    """Atomically persisted, single-worker extraction checkpoint."""

    def __init__(self, path: Path):
        self.path = Path(path)
        self._lock = threading.Lock()
        self._items = self._load()

    def _load(self) -> dict[str, dict[str, Any]]:
        if not self.path.exists():
            return {}
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise RuntimeError(f"Unable to load extraction state: {self.path}") from exc
        if not isinstance(data, dict):
            raise RuntimeError("Extraction state root must be an object.")
        return data

    def get(self, key: str) -> dict[str, Any] | None:
        with self._lock:
            item = self._items.get(key)
            return dict(item) if item else None

    def set(self, key: str, **values: Any) -> None:
        with self._lock:
            self._items[key] = {**self._items.get(key, {}), **values}
            self.path.parent.mkdir(parents=True, exist_ok=True)
            temporary = self.path.with_suffix(self.path.suffix + ".tmp")
            temporary.write_text(json.dumps(self._items, indent=2, sort_keys=True), encoding="utf-8")
            temporary.replace(self.path)
