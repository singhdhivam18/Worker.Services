import tempfile
import unittest
from pathlib import Path

from invoice_extraction_worker.ai_model import AiModelClient
from invoice_extraction_worker.config import AiModelConfig, AzureBlobConfig, RabbitMqConfig, WorkerConfig
from invoice_extraction_worker.read_rabbitmq import ExtractionMessage
from invoice_extraction_worker.state import ProcessingState
from invoice_extraction_worker.worker import InvoiceExtractionWorker


class FakeReader:
    def __init__(self, message): self.message, self.acks, self.rejects = message, [], []
    def connect(self): pass
    def receive(self): message, self.message = self.message, None; return message
    def acknowledge(self, tag): self.acks.append(tag)
    def reject(self, tag, *, requeue=True): self.rejects.append((tag, requeue))
    def close(self): pass


class FakeBlobReader:
    def download(self, path): return b"%PDF-1.7 invoice"


class FakeJsonWriter:
    def save(self, correlation_id, provider_type, blob_file_path, extracted):
        self.payload = (correlation_id, provider_type, blob_file_path, extracted)
        return "extractions/2026/08/16/c1.json", "https://storage.example/c1.json"


class WorkerTests(unittest.TestCase):
    def test_mock_processing_saves_then_acknowledges(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            config = WorkerConfig(
                RabbitMqConfig("host", "user", "pass"), AzureBlobConfig("account", "key", "container"),
                AiModelConfig(mode="mock"), state_file=Path(directory) / "state.json",
            )
            message = ExtractionMessage("c1", "IMAP", "invoices/2026/08/16/doc/a.pdf", 7)
            reader, writer = FakeReader(message), FakeJsonWriter()
            worker = InvoiceExtractionWorker(
                config, state=ProcessingState(config.state_file), rabbit_reader=reader,
                blob_reader=FakeBlobReader(), ai_client=AiModelClient(config.ai_model), json_writer=writer,
            )

            self.assertTrue(worker.poll_once())
            self.assertEqual(reader.acks, [7])
            self.assertEqual(reader.rejects, [])
            self.assertEqual(writer.payload[3]["invoice_number"], "DUMMY-001")
            key = worker._processing_key(message)
            self.assertEqual(worker.state.get(key)["status"], "COMPLETED")
