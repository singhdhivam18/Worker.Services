# Invoice Ingestion Worker

This service polls an IMAP mailbox for unread invoice attachments, uploads accepted files to Azure Blob Storage, and publishes a persistent JSON event to RabbitMQ queue `invoice.raw`.

```text
__main__.py
    -> WorkerConfig
    -> InvoiceIngestionWorker
    -> poll_once() / run_forever()
    -> ImapMailbox
    -> _process()
    -> AzureBlobClient
    -> RabbitMqClient
    -> invoice.raw
    -> ProcessingState
    -> COMPLETED
```

## Layout

```text
invoice_ingestion_worker/
  __main__.py       CLI entry point
  config.py         configuration dataclasses, loading, validation
  worker.py         workflow orchestration and idempotency decisions
  mailbox.py        IMAP discovery, filtering, extraction, marking seen
  azure_blob.py     Azure Blob client
  rabbitmq.py       standard-library AMQP 0-9-1 publisher
  state.py          atomic local processing checkpoint
tests/              offline unit tests
config.example.json safe configuration template
data/               local runtime checkpoint (ignored by Git)
```

## Setup

Install the sole third-party runtime dependency:

```powershell
python -m pip install -r requirements.txt
```

Copy `config.example.json` to `config.json`, then fill in endpoints and credentials. `config.json` is intentionally ignored by Git. Passwords and the Azure key may instead be provided via these environment variables, which take precedence over file values:

```text
INVOICE_MAILBOX_PASSWORD
INVOICE_AZURE_BLOB_ACCOUNT_KEY
INVOICE_RABBITMQ_PASSWORD
```

For Gmail, use the IMAP endpoint (`imap.gmail.com`) and a Google App Password; SMTP cannot read a mailbox. Azure uses the configured account key and creates or verifies the configured container. RabbitMQ uses AMQP 0-9-1 directly over TCP (optionally TLS), declares durable queue `invoice.raw`, and publishes via the default exchange with routing key `invoice.raw`.

## Run

From the repository root, process one mailbox poll:

```powershell
python -m invoice_ingestion_worker --once
```

Run continuously using `worker.poll_interval_seconds`:

```powershell
python -m invoice_ingestion_worker
```

Use another configuration file with `--config path/to/config.json`.

## Processing state and idempotency

`data/ingestion-state.json` is an atomically written local checkpoint suitable for one worker instance. Its deterministic key is `Message-ID:attachment-part-id`; it is never a random UUID. A completed item is skipped, so it is not uploaded or published again. `document_id` and `correlation_id` are generated once and retained across retries.

The state progresses through `RECEIVED`, `UPLOADED`, `PUBLISHED`, and `COMPLETED`; a processing exception becomes `FAILED`. An Azure failure prevents publishing. A RabbitMQ failure never marks the item completed, so the next poll can retry. The message is marked seen only after every accepted attachment in that email has completed successfully.

This is an at-least-once workflow: a process termination after RabbitMQ accepts the publish but before the local checkpoint is saved can result in a later duplicate. Consumers should de-duplicate by `document_id`.

## Event contract

Messages are compact JSON with `event: "InvoiceDocumentIngested"`, `document_id`, `correlation_id`, email and attachment identifiers, filename/type/hash, blob name and URL, and receipt time. AMQP properties are:

- `content-type: application/json`
- persistent delivery mode
- `correlation-id`
- `message-id` (`document_id`)

## Tests

All unit tests are offline and mock external services:

```powershell
python -m unittest discover -s tests -v
```

Live Gmail, Azure, and RabbitMQ checks are deliberately not part of this test suite; run the worker against configured infrastructure only when you intend to poll the mailbox and ingest available invoices.
