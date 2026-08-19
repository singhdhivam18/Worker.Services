from __future__ import annotations

import json
import threading
from pathlib import Path
from typing import Any


class ProcessingState:
    """Local idempotency and processing checkpoint store."""

    def __init__(self, path: Path):
        self.path = Path(path)
        self._lock = threading.Lock()
        self._items: dict[str, dict[str, Any]] = self._load()

    def _load(self) -> dict[str, dict[str, Any]]:
        """Load previously persisted processing state."""

        if not self.path.exists():
            return {}

        try:
            data = json.loads(
                self.path.read_text(
                    encoding="utf-8"
                )
            )

            if not isinstance(data, dict):
                raise ValueError("Processing state root must be an object.")

            return data

        except (json.JSONDecodeError, OSError) as exc:
            raise RuntimeError(
                f"Unable to load processing state: {self.path}"
            ) from exc

    def get(
        self,
        key: str,
    ) -> dict[str, Any] | None:
        """Return the complete state record for a key."""

        with self._lock:

            item = self._items.get(key)

            if item is None:
                return None

            return dict(item)

    def has_completed(
        self,
        key: str,
    ) -> bool:
        """
        Return True when processing has completely finished.
        """

        with self._lock:

            return (
                self._items
                .get(key, {})
                .get("status")
                == "COMPLETED"
            )

    def set(
        self,
        key: str,
        **values: Any,
    ) -> None:
        """Create or update a processing checkpoint. """
        with self._lock:

            current = self._items.get(
                key,
                {},
            )

            self._items[key] = {
                **current,
                **values,
            }

            self._save()

    def _save(self) -> None:
        """Persist state atomically."""

        self.path.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

        temporary_path = self.path.with_suffix(
            self.path.suffix + ".tmp"
        )

        temporary_path.write_text(
            json.dumps(
                self._items,
                indent=2,
                sort_keys=True,
            ),
            encoding="utf-8",
        )

        temporary_path.replace(
            self.path
        )
