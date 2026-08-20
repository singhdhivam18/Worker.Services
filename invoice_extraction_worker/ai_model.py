from __future__ import annotations

import json
import mimetypes
import os
import uuid
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from .config import AiModelConfig


class AiModelClient:
    """HTTP client for DocXtract invoice extraction."""

    def __init__(self, config: AiModelConfig) -> None:
        self.config = config

    def extract(
        self,
        file_content: bytes,
        file_name: str,
        content_type: str,
    ) -> dict[str, Any]:

        if not file_content:
            raise ValueError(
                "AI_MODEL: invoice content cannot be empty."
            )

        if self.config.mode == "mock":
            return {
                "success": True,
                "data": {
                    "invoice_number": "DUMMY-001",
                    "invoice_date": "2026-08-16",
                    "vendor_name": "Dummy Vendor",
                    "line_items": [],
                },
            }

        if self.config.mode != "api":
            raise ValueError(
                f"AI_MODEL: unsupported mode '{self.config.mode}'."
            )

        return self._extract_via_api(
            file_content=file_content,
            file_name=file_name,
            content_type=content_type,
        )

    def _extract_via_api(
        self,
        file_content: bytes,
        file_name: str,
        content_type: str,
    ) -> dict[str, Any]:

        # --------------------------------------------------
        # 1. Read API key from environment
        # --------------------------------------------------

        api_key = os.getenv("DOCXTRACT_API_KEY")

        if not api_key:
            raise RuntimeError(
                "AI_MODEL: DOCXTRACT_API_KEY is not configured."
            )

        # --------------------------------------------------
        # 2. Create multipart boundary
        # --------------------------------------------------

        boundary = (
            f"----invoice-extraction-{uuid.uuid4().hex}"
        )

        media_type = (
            content_type
            or mimetypes.guess_type(file_name)[0]
            or "application/octet-stream"
        )

        safe_file_name = Path(file_name).name

        # --------------------------------------------------
        # 3. DocXtract options
        # --------------------------------------------------

        options = {
            "model": self.config.model,
            "document_type": self.config.document_type,
        }

        # --------------------------------------------------
        # 4. Build multipart/form-data
        # --------------------------------------------------

        body = (
            # FILE
            f"--{boundary}\r\n".encode("utf-8")
            + (
                f'Content-Disposition: form-data; '
                f'name="file"; '
                f'filename="{safe_file_name}"\r\n'
            ).encode("utf-8")
            + f"Content-Type: {media_type}\r\n\r\n".encode("utf-8")
            + file_content
            + b"\r\n"

            # OPTIONS
            + f"--{boundary}\r\n".encode("utf-8")
            + b'Content-Disposition: form-data; name="options"\r\n'
            + b"Content-Type: application/json\r\n\r\n"
            + json.dumps(
                options,
                separators=(",", ":"),
            ).encode("utf-8")
            + b"\r\n"

            # END
            + f"--{boundary}--\r\n".encode("utf-8")
        )

        # --------------------------------------------------
        # 5. HTTP headers
        # --------------------------------------------------

        headers = {
            "Authorization": f"Bearer {api_key}",
            "Content-Type": (
                f"multipart/form-data; boundary={boundary}"
            ),
            "Accept": "application/json",
             "User-Agent": self.config.user_agent,
        }

        # --------------------------------------------------
        # 6. Create POST request
        # --------------------------------------------------

        request = Request(
            self.config.endpoint,
            data=body,
            headers=headers,
            method="POST",
        )

        # --------------------------------------------------
        # 7. Call DocXtract
        # --------------------------------------------------

        try:
            with urlopen(
                request,
                timeout=self.config.timeout_seconds,
            ) as response:

                response_body = response.read().decode(
                    "utf-8",
                    errors="replace",
                )

        except HTTPError as exc:

            error_body = exc.read().decode(
                "utf-8",
                errors="replace",
            )

            raise RuntimeError(
                "AI_MODEL: DocXtract API returned "
                f"HTTP {exc.code}: {error_body}"
            ) from exc

        except URLError as exc:

            raise RuntimeError(
                f"AI_MODEL: DocXtract network request failed: {exc}"
            ) from exc

        except TimeoutError as exc:

            raise RuntimeError(
                "AI_MODEL: DocXtract request timed out."
            ) from exc

        # --------------------------------------------------
        # 8. Parse JSON response
        # --------------------------------------------------

        try:
            result = json.loads(response_body)
        except json.JSONDecodeError as exc:
            raise RuntimeError(
                "AI_MODEL: DocXtract returned invalid JSON."
            ) from exc

        if not isinstance(result, dict):
            raise RuntimeError(
                "AI_MODEL: DocXtract response must be a JSON object."
            )

        # --------------------------------------------------
        # 9. Handle API-level failure
        # --------------------------------------------------

        if result.get("success") is False:
            error = result.get("error")

            raise RuntimeError(
                "AI_MODEL: DocXtract extraction failed: "
                f"{error if error else result}"
            )

        return result