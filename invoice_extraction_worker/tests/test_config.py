import json
import tempfile
import unittest
from pathlib import Path

from invoice_extraction_worker.config import WorkerConfig


class ConfigTests(unittest.TestCase):
    def _config_path(self, data: dict) -> Path:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        path = Path(directory.name) / "config.json"
        path.write_text(json.dumps(data), encoding="utf-8")
        return path

    def _valid_data(self) -> dict:
        return {
            "rabbitmq": {"host": "rabbit", "username": "user", "password": "password"},
            "azure_blob": {"account_name": "account", "account_key": "key", "container": "invoices"},
            "ai_model": {"mode": "mock"},
        }

    def test_loads_mock_configuration(self) -> None:
        config = WorkerConfig.from_file(self._config_path(self._valid_data()))
        config.validate()
        self.assertEqual(config.rabbitmq.queue, "invoice.raw")

    def test_api_mode_requires_endpoint(self) -> None:
        data = self._valid_data()
        data["ai_model"] = {"mode": "api"}
        with self.assertRaisesRegex(ValueError, "endpoint"):
            WorkerConfig.from_file(self._config_path(data)).validate()
