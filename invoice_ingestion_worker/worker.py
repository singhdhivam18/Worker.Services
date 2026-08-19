from __future__ import annotations

import hashlib
import json
import logging
import time
import uuid
from pathlib import Path
from typing import TYPE_CHECKING, Protocol

from .config import WorkerConfig
from .mailbox import ImapMailbox
from .rabbitmq import RabbitMqClient
from .state import ProcessingState

LOG = logging.getLogger("invoice_ingestion")

if TYPE_CHECKING:
    from .azure_blob import AzureBlobClient


class BlobUploader(Protocol):
    def upload(
        self,
        blob_name: str,
        content: bytes,
        content_type: str,
    ) -> str: ...


class InvoiceIngestionWorker:

    def __init__(
        self,
        config: WorkerConfig,
        *,
        state: ProcessingState | None = None,
        blob_client: BlobUploader | None = None,
    ):
        self.config = config
        self.state = state or ProcessingState(config.state_file)
        if blob_client is None:
            # Keep the CLI/help path usable until runtime dependencies have
            # been installed; a real worker still creates the Azure client.
            from .azure_blob import AzureBlobClient

            blob_client = AzureBlobClient(config.azure_blob)

        self.blob = blob_client

    def run_forever(self) -> None:
        LOG.info("invoice_ingestion_worker_started")

        while True:
            try:
                self.poll_once()

            except Exception:
                LOG.exception("mailbox_poll_failed")

            time.sleep(self.config.poll_interval_seconds)

    def poll_once(self) -> None:

        with ImapMailbox(self.config.mailbox) as mailbox:

            candidates = mailbox.unread_invoices(self.config)

            LOG.info(
                "invoice_emails_discovered count=%d",
                len(candidates),
            )

            for mail in candidates:

                all_done = True

                for attachment in mail.attachments:

                    key = self._create_processing_key(
                        mail,
                        attachment,
                    )

                    try:
                        self._process(
                            mail,
                            attachment,
                            key,
                        )

                    except Exception as exc:

                        all_done = False

                        self.state.set(
                            key,
                            status="FAILED",
                            error=str(exc),
                        )

                        LOG.exception(
                            "invoice_ingestion_failed " "key=%s",
                            key,
                        )

                if all_done and self.config.mailbox.mark_seen_after_success:
                    mailbox.mark_seen(mail.uid)

    @staticmethod
    def _create_processing_key(
        mail,
        attachment,
    ) -> str:
        """
        Stable identifier for an email attachment.

        Do not use a random UUID here.
        """

        return f"{mail.message_id}:" f"{attachment.part_id}"

    def _process(self,mail,attachment,key: str,) -> None:
        """Calculate document fingerprint"""
        sha256 = hashlib.sha256(attachment.content).hexdigest()
        """Check existing processing state"""
        existing = self.state.get(key)

        if existing:

            status = existing.get("status")

            if status == "COMPLETED":
                LOG.info(
                    "invoice_already_completed " "key=%s",
                    key,
                )
                return
            document_id = existing.get("document_id")
            correlation_id = existing.get("correlation_id")
            blob_name = existing.get("blob_name")

        else:

            document_id = None
            correlation_id = None
            blob_name = None
        """Create stable IDs only once"""

        if not document_id:
            document_id = uuid.uuid4().hex

        if not correlation_id:
            correlation_id = uuid.uuid4().hex
        """Create deterministic blob name"""
        safe_name = Path(attachment.filename).name or "invoice.pdf"

        if not blob_name:

            blob_name = (
                f"invoices/"
                f"{mail.received_at:%Y/%m/%d}/"
                f"{document_id}/"
                f"{safe_name}"
            )
        """Persist RECEIVED state"""
        self.state.set(
            key,
            status="RECEIVED",
            document_id=document_id,
            correlation_id=correlation_id,
            blob_name=blob_name,
            sha256=sha256,
            file_name=safe_name,
            content_type=(attachment.content_type),
        )
        """Upload to Azure only if not already uploaded"""
        current_status = existing.get("status") if existing else None

        if current_status not in {
            "UPLOADED",
            "PUBLISHED",
            "COMPLETED",
        }:

            LOG.info(
                "uploading_invoice " "document_id=%s " "blob_name=%s",
                document_id,
                blob_name,
            )

            blob_url = self.blob.upload(
                blob_name,
                attachment.content,
                attachment.content_type,
            )

            self.state.set(
                key,
                status="UPLOADED",
                document_id=document_id,
                correlation_id=correlation_id,
                blob_name=blob_name,
                blob_url=blob_url,
                sha256=sha256,
            )

        else:

            blob_url = existing.get("blob_url") if existing else None

            LOG.info(
                "invoice_already_uploaded " "document_id=%s",
                document_id,
            )
        """Don't publish if already published"""
        latest = self.state.get(key)

        if latest:

            current_status = latest.get("status")

        else:

            current_status = None

        if current_status in {
            "PUBLISHED",
            "COMPLETED",
        }:

            LOG.info(
                "invoice_already_published " "document_id=%s",
                document_id,
            )

            if current_status != "COMPLETED":

                self.state.set(
                    key,
                    status="COMPLETED",
                )

            return
        """Build RabbitMQ event"""
        payload = {
            "event": "InvoiceDocumentIngested",
            "schema_version": 1,
            "document_id": document_id,
            "correlation_id": correlation_id,
            "source": "IMAP",
            "email_message_id": mail.message_id,
            "email_uid": mail.uid,
            "attachment_id": attachment.part_id,
            "file_name": safe_name,
            "content_type": attachment.content_type,
            "sha256": sha256,
            "blob_name": blob_name,
            "blob_url": blob_url,
            "received_at": (mail.received_at.isoformat()),
        }
        """ Publish RabbitMQ event"""
        LOG.info(
            "publishing_invoice_event " "document_id=%s",
            document_id,
        )

        with RabbitMqClient(self.config.rabbitmq) as queue:

            queue.publish(
                json.dumps(
                    payload,
                    separators=(",", ":"),
                ).encode("utf-8"),
                document_id,
                correlation_id,
            )
        """Mark PUBLISHED"""
        self.state.set(
            key,
            status="PUBLISHED",
            document_id=document_id,
            correlation_id=correlation_id,
            blob_name=blob_name,
            sha256=sha256,
        )
        """ Mark COMPLETED"""
        self.state.set(
            key,
            status="COMPLETED",
        )

        LOG.info(
            "invoice_ingested " "document_id=%s " "correlation_id=%s " "blob_name=%s",
            document_id,
            correlation_id,
            blob_name,
        )
