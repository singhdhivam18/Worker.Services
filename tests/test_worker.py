import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

from invoice_ingestion_worker.config import (
    AttachmentRule, AzureBlobConfig, FilteringConfig, MailboxConfig,
    RabbitMqConfig, WorkerConfig,
)
from invoice_ingestion_worker.mailbox import Attachment, Mail
from invoice_ingestion_worker.state import ProcessingState
from invoice_ingestion_worker.worker import InvoiceIngestionWorker


class FakeBlob:
    def __init__(self, error: Exception | None = None) -> None:
        self.error = error
        self.calls = 0

    def upload(self, blob_name: str, content: bytes, content_type: str) -> str:
        self.calls += 1
        if self.error:
            raise self.error
        return f"https://storage.example/{blob_name}"


class FakeQueue:
    published: list[tuple[bytes, str, str]] = []
    error: Exception | None = None

    def __init__(self, config) -> None:
        pass

    def __enter__(self):
        if self.error:
            raise self.error
        return self

    def __exit__(self, *args) -> None:
        return None

    def publish(self, body: bytes, message_id: str, correlation_id: str) -> None:
        self.published.append((body, message_id, correlation_id))


class FakeMailbox:
    mails: list[Mail] = []
    seen_uids: list[str] = []

    def __init__(self, config) -> None:
        pass

    def __enter__(self):
        return self

    def __exit__(self, *args) -> None:
        return None

    def unread_invoices(self, config) -> list[Mail]:
        return self.mails

    def mark_seen(self, uid: str) -> None:
        self.seen_uids.append(uid)


class WorkerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.config = WorkerConfig(
            mailbox=MailboxConfig("imap.example", "user", "password"),
            azure_blob=AzureBlobConfig("account", "key", "invoices"),
            rabbitmq=RabbitMqConfig("rabbit.example", "user", "password"),
            filtering=FilteringConfig([AttachmentRule("pdf", 1, 1000, ["application/pdf"], [".pdf"], ["invoice"])]),
            state_file=Path(self.directory.name) / "state.json",
        )
        self.mail = Mail("1", "<message@example>", "sender@example.com", "Invoice", datetime(2026, 1, 2, tzinfo=timezone.utc), [])
        self.attachment = Attachment("1", "2", "invoice.pdf", "application/pdf", b"pdf")
        self.key = InvoiceIngestionWorker._create_processing_key(self.mail, self.attachment)
        FakeQueue.published = []
        FakeQueue.error = None
        FakeMailbox.mails = [self.mail]
        FakeMailbox.seen_uids = []

    def _worker(self, blob: FakeBlob) -> InvoiceIngestionWorker:
        return InvoiceIngestionWorker(self.config, state=ProcessingState(self.config.state_file), blob_client=blob)

    def test_successful_processing_completes_and_publishes_once(self) -> None:
        worker = self._worker(FakeBlob())
        with patch("invoice_ingestion_worker.worker.RabbitMqClient", FakeQueue):
            worker._process(self.mail, self.attachment, self.key)

        self.assertTrue(worker.state.has_completed(self.key))
        self.assertEqual(len(FakeQueue.published), 1)

    def test_completed_item_is_not_uploaded_or_published_again(self) -> None:
        blob = FakeBlob()
        worker = self._worker(blob)
        worker.state.set(self.key, status="COMPLETED")
        with patch("invoice_ingestion_worker.worker.RabbitMqClient", FakeQueue):
            worker._process(self.mail, self.attachment, self.key)

        self.assertEqual(blob.calls, 0)
        self.assertEqual(FakeQueue.published, [])

    def test_azure_failure_does_not_publish(self) -> None:
        worker = self._worker(FakeBlob(RuntimeError("Azure unavailable")))
        with patch("invoice_ingestion_worker.worker.RabbitMqClient", FakeQueue):
            with self.assertRaisesRegex(RuntimeError, "Azure unavailable"):
                worker._process(self.mail, self.attachment, self.key)

        self.assertEqual(FakeQueue.published, [])

    def test_rabbitmq_failure_marks_failed_and_leaves_email_unseen(self) -> None:
        worker = self._worker(FakeBlob())
        FakeQueue.error = RuntimeError("Rabbit unavailable")
        self.mail.attachments = [self.attachment]
        with (
            patch("invoice_ingestion_worker.worker.ImapMailbox", FakeMailbox),
            patch("invoice_ingestion_worker.worker.RabbitMqClient", FakeQueue),
        ):
            worker.poll_once()

        self.assertFalse(worker.state.has_completed(self.key))
        self.assertEqual(worker.state.get(self.key)["status"], "FAILED")
        self.assertEqual(FakeMailbox.seen_uids, [])
