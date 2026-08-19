# Invoice Extraction Worker

Consumes one invoice event at a time from RabbitMQ `invoice.raw`, downloads the exact source PDF from Azure Blob Storage, invokes a replaceable AI extraction client, and writes correlated JSON back to Azure. It is independent of the ingestion package and does not contain OCR, local models, databases, or validation rules.

```text
RabbitMQ JSON -> read_rabbitmq.py -> worker.py -> read_blob.py
  -> invoice PDF bytes -> ai_model.py -> extracted JSON -> read_json.py
  -> Azure extraction JSON -> ACK RabbitMQ -> COMPLETED
```

`worker.py` is the only orchestrator. The reader contains AMQP 0-9-1 consumer mechanics only; Azure readers/writers contain storage operations only; the AI client contains mock/HTTP API behavior only.

## Setup

```powershell
cd E:\DocExtractAgent
python -m venv invoice_extraction_worker\.venv
invoice_extraction_worker\.venv\Scripts\activate
python -m pip install -r invoice_extraction_worker\requirements.txt
Copy-Item invoice_extraction_worker\config.example.json invoice_extraction_worker\config.json
```

Fill `config.json` with the RabbitMQ and Azure credentials. It is ignored by Git. In mock mode, no AI endpoint is needed. In API mode, set `ai_model.endpoint` and optionally `ai_model.api_key`; the client sends the PDF using `multipart/form-data` with field name `file`.

Environment variable overrides use the pattern `INVOICE_EXTRACTION_<SECTION>_<FIELD>`, for example `INVOICE_EXTRACTION_RABBITMQ_PASSWORD`, `INVOICE_EXTRACTION_AZURE_BLOB_ACCOUNT_KEY`, and `INVOICE_EXTRACTION_AI_MODEL_API_KEY`.

## Run

```powershell
cd E:\DocExtractAgent
invoice_extraction_worker\.venv\Scripts\activate
python -m invoice_extraction_worker --once
python -m invoice_extraction_worker
python -m unittest discover -s invoice_extraction_worker/tests -v
```

## Contracts and reliability

The preferred event fields are `correlation_id`, `provider_type`, and `blob_file_path`. For compatibility with the existing ingestion publisher, `source` is accepted in place of `provider_type` and `blob_name` in place of `blob_file_path`.

The final blob is written deterministically as `extractions/YYYY/MM/DD/{correlation_id}.json`, using the date from the input invoice path when available. Its body is:

```json
{
  "correlation_id": "...",
  "provider_type": "IMAP",
  "file_path": "invoices/.../invoice.pdf",
  "extracted_invoice_line_item": {}
}
```

The worker records `RECEIVED`, `DOWNLOADED`, `EXTRACTED`, `SAVED`, `COMPLETED`, or `FAILED` in `data/extraction-state.json`. It ACKs only after upload succeeds; failures are rejected with `requeue=True`. A retry after a saved-but-unacknowledged output only acknowledges that delivery, avoiding a second AI call.

Live RabbitMQ/Azure/API execution is intentionally not part of the test suite.
