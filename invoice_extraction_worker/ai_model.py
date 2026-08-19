from __future__ import annotations

import json
import mimetypes
import uuid
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from .config import AiModelConfig


class AiModelClient:
    """Replaceable HTTP extraction client with an offline mock mode."""

    def __init__(self, config: AiModelConfig):
        self.config = config

    def extract(self, file_content: bytes, file_name: str, content_type: str) -> dict[str, Any]:
        if not file_content:
            raise ValueError("AI_MODEL: invoice content cannot be empty.")
        if self.config.mode == "mock":
            return {
                "invoice_number": "DUMMY-001",
                "invoice_date": "2026-08-16",
                "vendor_name": "Dummy Vendor",
                "line_items": [],
            }
        return self._extract_via_api(file_content, file_name, content_type)

    def _extract_via_api(self, file_content: bytes, file_name: str, content_type: str) -> dict[str, Any]:
        boundary = f"----invoice-extraction-{uuid.uuid4().hex}"
        media_type = content_type or mimetypes.guess_type(file_name)[0] or "application/octet-stream"
        body = (
            f"--{boundary}\r\n".encode()
            + f'Content-Disposition: form-data; name="file"; filename="{Path(file_name).name}"\r\n'.encode()
            + f"Content-Type: {media_type}\r\n\r\n".encode()
            + file_content
            + f"\r\n--{boundary}--\r\n".encode()
        )
        headers = {"Content-Type": f"multipart/form-data; boundary={boundary}", "Accept": "application/json"}
        if self.config.api_key:
            headers["Authorization"] = f"Bearer {self.config.api_key}"
        request = Request(self.config.endpoint, data=body, headers=headers, method="POST")
        try:
            with urlopen(request, timeout=self.config.timeout_seconds) as response:
                result = json.loads(response.read().decode("utf-8"))
        except (HTTPError, URLError, TimeoutError, json.JSONDecodeError) as exc:
            raise RuntimeError("AI_MODEL: extraction API request failed.") from exc
        if not isinstance(result, dict):
            raise RuntimeError("AI_MODEL: extraction API response must be a JSON object.")
        return result
