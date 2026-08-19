import json
import tempfile
import unittest
from pathlib import Path

from invoice_ingestion_worker.config import WorkerConfig


class WorkerConfigTests(unittest.TestCase):
    def _write_config(self, data: dict) -> Path:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        path = Path(directory.name) / "config.json"
        path.write_text(json.dumps(data), encoding="utf-8")
        return path

    def test_example_configuration_loads_and_validates(self) -> None:
        path = Path(__file__).parents[1] / "config.example.json"
        data = json.loads(path.read_text(encoding="utf-8"))
        data["mailbox"]["password"] = "mail-password"
        data["azure_blob"]["account_name"] = "storageaccount"
        data["azure_blob"]["account_key"] = "storage-key"
        data["rabbitmq"]["username"] = "worker"
        data["rabbitmq"]["password"] = "rabbit-password"

        config = WorkerConfig.from_file(self._write_config(data))
        config.validate()
        self.assertEqual(config.rabbitmq.queue, "invoice.raw")

    def test_invalid_port_is_rejected(self) -> None:
        path = Path(__file__).parents[1] / "config.example.json"
        data = json.loads(path.read_text(encoding="utf-8"))
        data["mailbox"]["password"] = "mail-password"
        data["azure_blob"]["account_name"] = "storageaccount"
        data["azure_blob"]["account_key"] = "storage-key"
        data["rabbitmq"]["username"] = "worker"
        data["rabbitmq"]["password"] = "rabbit-password"
        data["rabbitmq"]["port"] = 0

        with self.assertRaisesRegex(ValueError, "rabbitmq.port"):
            WorkerConfig.from_file(self._write_config(data)).validate()

    def test_missing_required_configuration_is_rejected(self) -> None:
        data = json.loads((Path(__file__).parents[1] / "config.example.json").read_text(encoding="utf-8"))
        with self.assertRaisesRegex(ValueError, "mailbox.password"):
            WorkerConfig.from_file(self._write_config(data)).validate()
