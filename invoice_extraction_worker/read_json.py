from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

from .read_blob import AzureBlobJsonWriter


class ExtractionJsonWriter:
    """Builds correlation-preserving final JSON and delegates its upload."""

    def __init__(self, blob_writer: AzureBlobJsonWriter):
        self._blob_writer = blob_writer

    @staticmethod
    def output_path(correlation_id: str, blob_file_path: str) -> str:
        parts = blob_file_path.split("/")
        if len(parts) >= 4 and parts[0] == "invoices" and all(part.isdigit() for part in parts[1:4]):
            date_path = "/".join(parts[1:4])
        else:
            date_path = datetime.now(timezone.utc).strftime("%Y/%m/%d")
        return f"extractions/{date_path}/{correlation_id}.json"

    def save(self, correlation_id: str, provider_type: str, blob_file_path: str, extracted_json: dict[str, Any]) -> tuple[str, str]:
        payload = {
            "correlation_id": correlation_id,
            "provider_type": provider_type,
            "file_path": blob_file_path,
            "extracted_invoice_line_item": extracted_json,
        }
        blob_path = self.output_path(correlation_id, blob_file_path)
        return blob_path, self._blob_writer.upload(blob_path, json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
