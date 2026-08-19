from __future__ import annotations

import hashlib
import logging
import time
from pathlib import Path

from .ai_model import AiModelClient
from .config import WorkerConfig
from .publish_rabbitmq import RabbitMqPublisher
from .read_blob import AzureBlobJsonWriter, AzureBlobReader
from .read_json import ExtractionJsonWriter
from .read_rabbitmq import ExtractionMessage, RabbitMqReader
from .state import ProcessingState


LOG = logging.getLogger("invoice_extraction.worker")


class InvoiceExtractionWorker:
    """Orchestrates consume -> download -> extract -> save -> publish -> ACK."""

    def __init__(
        self,
        config: WorkerConfig,
        *,
        state: ProcessingState | None = None,
        rabbit_reader: RabbitMqReader | None = None,
        rabbit_publisher: RabbitMqPublisher | None = None,
        blob_reader: AzureBlobReader | None = None,
        ai_client: AiModelClient | None = None,
        json_writer: ExtractionJsonWriter | None = None,
    ):
        self.config = config

        self.state = state or ProcessingState(config.state_file)

        self.rabbit_reader = (
            rabbit_reader
            or RabbitMqReader(config.rabbitmq)
        )

        self.rabbit_publisher = (
            rabbit_publisher
            or RabbitMqPublisher(config.rabbitmq)
        )

        self.blob_reader = (
            blob_reader
            or AzureBlobReader(config.azure_blob)
        )

        self.ai_client = (
            ai_client
            or AiModelClient(config.ai_model)
        )

        self.json_writer = (
            json_writer
            or ExtractionJsonWriter(
                AzureBlobJsonWriter(config.azure_blob)
            )
        )

    def close(self) -> None:
        """Close RabbitMQ consumer and publisher connections."""
        try:
            self.rabbit_reader.close()
        finally:
            self.rabbit_publisher.close()

        LOG.info("invoice_extraction_worker_connections_closed")

    def run_forever(self) -> None:
        LOG.info("invoice_extraction_worker_started")

        self.rabbit_reader.connect()
        self.rabbit_publisher.connect()

        try:
            while True:
                self.poll_once()
                time.sleep(self.config.poll_interval_seconds)
        finally:
            self.close()

    def poll_once(self) -> bool:
        LOG.info("invoice_extraction_poll_started")
        # Connect to RabbitMQ consumer
        self.rabbit_reader.connect()

        LOG.info(
            "invoice_extraction_waiting_for_message queue=%s",
            self.config.rabbitmq.queue,
        )

        # ---------------------------------------------------------
        # 2. Connect publisher
        # ---------------------------------------------------------

        self.rabbit_publisher.connect()

        LOG.info(
            "invoice_extraction_publisher_ready"
        )
        """Receive one RabbitMQ message"""
        message = self.rabbit_reader.receive()

        if message is None:
            LOG.info(
                "invoice_extraction_no_message queue=%s",
                self.config.rabbitmq.queue,
            )
            return False

        LOG.info(
            "invoice_extraction_message_received "
            "correlation_id=%s provider_type=%s blob_url=%s",
            message.correlation_id,
            message.provider_type,
            message.blob_url,
        )

        try:
            self._process_message(message)

            LOG.info(
                "invoice_extraction_poll_completed "
                "correlation_id=%s",
                message.correlation_id,
            )

            return True

        except Exception as exc:
            key = self._processing_key(message)

            self.state.set(
                key,
                status="FAILED",
                error=str(exc),
            )

            LOG.exception(
                "invoice_extraction_failed correlation_id=%s",
                message.correlation_id,
            )

            try:
                self.rabbit_reader.reject(
                    message.delivery_tag,
                    requeue=True,
                )

                LOG.info(
                    "invoice_extraction_message_requeued "
                    "correlation_id=%s delivery_tag=%s",
                    message.correlation_id,
                    message.delivery_tag,
                )

            except Exception:
                LOG.exception(
                    "invoice_extraction_requeue_failed "
                    "correlation_id=%s",
                    message.correlation_id,
                )

            return False

    def _process_message(
        self,
        message: ExtractionMessage,
    ) -> None:

        key = self._processing_key(message)

        LOG.info(
            "invoice_extraction_processing_started "
            "correlation_id=%s",
            message.correlation_id,
        )
        """Check previous processing state"""
        existing = self.state.get(key)

        if existing and existing.get("status") in {
            "SAVED",
            "COMPLETED",
        }:
            LOG.info(
                "invoice_extraction_existing_result_found "
                "correlation_id=%s status=%s",
                message.correlation_id,
                existing.get("status"),
            )

            output_path = existing.get("output_path")

            if output_path:
                LOG.info(
                    "invoice_extraction_republishing_success "
                    "correlation_id=%s output=%s",
                    message.correlation_id,
                    output_path,
                )

                self.rabbit_publisher.publish(
                    {
                        "correlation_id": message.correlation_id,
                        "provider_type": message.provider_type,
                        "status": "success",
                        "result_blob_path": output_path,
                    }
                )

                LOG.info(
                    "invoice_extraction_success_event_published "
                    "correlation_id=%s output=%s",
                    message.correlation_id,
                    output_path,
                )

            self.rabbit_reader.acknowledge(
                message.delivery_tag
            )

            self.state.set(
                key,
                status="COMPLETED",
            )

            LOG.info(
                "invoice_extraction_acknowledged_saved_item "
                "correlation_id=%s",
                message.correlation_id,
            )

            return
        """RECEIVED"""
        LOG.info(
            "invoice_extraction_message_received_for_processing "
            "correlation_id=%s blob_url=%s",
            message.correlation_id,
            message.blob_url,
        )

        self.state.set(
            key,
            status="RECEIVED",
            correlation_id=message.correlation_id,
            blob_url=message.blob_url,
        )
        """DOWNLOAD INVOICE"""
        LOG.info(
            "invoice_extraction_downloading_invoice "
            "correlation_id=%s",
            message.correlation_id,
        )

        content = self.blob_reader.download(
            message.blob_url
        )

        LOG.info(
            "invoice_extraction_invoice_downloaded "
            "correlation_id=%s size=%d",
            message.correlation_id,
            len(content),
        )

        self.state.set(
            key,
            status="DOWNLOADED",
        )
        """EXTRACT INVOICE"""
        file_name = Path(
            message.blob_url
        ).name

        LOG.info(
            "invoice_extraction_ai_started "
            "correlation_id=%s file=%s",
            message.correlation_id,
            file_name,
        )

        extracted = self.ai_client.extract(
            content,
            file_name,
            "application/pdf",
        )

        LOG.info(
            "invoice_extraction_ai_completed "
            "correlation_id=%s",
            message.correlation_id,
        )

        self.state.set(
            key,
            status="EXTRACTED",
        )
        """ SAVE FINAL JSON"""
        LOG.info(
            "invoice_extraction_json_save_started "
            "correlation_id=%s",
            message.correlation_id,
        )

        output_path, output_url = self.json_writer.save(
            message.correlation_id,
            message.provider_type,
            message.blob_url,
            extracted,
        )

        LOG.info(
            "invoice_extraction_json_save_completed "
            "correlation_id=%s output=%s",
            message.correlation_id,
            output_path,
        )

        self.state.set(
            key,
            status="SAVED",
            output_path=output_path,
            output_url=output_url,
        )
        """PUBLISH COMPLETION EVENT"""
        completion_event = {
            "correlation_id": message.correlation_id,
            "provider_type": message.provider_type,
            "status": "success",
            "result_blob_path": output_path,
        }

        LOG.info(
            "invoice_extraction_publishing_success_event "
            "correlation_id=%s queue=%s",
            message.correlation_id,
            self.rabbit_publisher.completion_queue,
        )

        self.rabbit_publisher.publish(
            completion_event
        )

        LOG.info(
            "invoice_extraction_success_event_published "
            "correlation_id=%s output=%s",
            message.correlation_id,
            output_path,
        )
        """ACK ORIGINAL MESSAGE"""
        LOG.info(
            "invoice_extraction_acknowledging_original_message "
            "correlation_id=%s delivery_tag=%s",
            message.correlation_id,
            message.delivery_tag,
        )

        self.rabbit_reader.acknowledge(
            message.delivery_tag
        )

        LOG.info(
            "invoice_extraction_original_message_acknowledged "
            "correlation_id=%s delivery_tag=%s",
            message.correlation_id,
            message.delivery_tag,
        )
        """completed"""
        self.state.set(
            key,
            status="COMPLETED",
        )

        LOG.info(
            "invoice_extraction_completed "
            "correlation_id=%s output=%s",
            message.correlation_id,
            output_path,
        )

    @staticmethod
    def _processing_key(
        message: ExtractionMessage,
    ) -> str:
        return hashlib.sha256(
            f"{message.correlation_id}:{message.blob_url}".encode(
                "utf-8"
            )
        ).hexdigest()