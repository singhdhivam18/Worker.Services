from __future__ import annotations

import json

from invoice_extraction_worker.ai_model import AiModelClient
from invoice_extraction_worker.config import WorkerConfig


config = WorkerConfig.from_file("config.json")
config.validate()

client = AiModelClient(config.ai_model)

pdf_path = "test_invoice.pdf"

with open(pdf_path, "rb") as file:
    pdf_content = file.read()

result = client.extract(
    file_content=pdf_content,
    file_name="test_invoice.pdf",
    content_type="application/pdf",
)

print(json.dumps(result, indent=2))