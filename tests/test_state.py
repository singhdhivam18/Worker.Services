import tempfile
import unittest
from pathlib import Path

from invoice_ingestion_worker.state import ProcessingState


class ProcessingStateTests(unittest.TestCase):
    def test_persists_completed_item(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "state.json"
            state = ProcessingState(path)
            state.set("message:1", status="COMPLETED", document_id="doc")

            restored = ProcessingState(path)
            self.assertTrue(restored.has_completed("message:1"))
            self.assertEqual(restored.get("message:1")["document_id"], "doc")

    def test_corrupt_state_is_not_silently_discarded(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "state.json"
            path.write_text("not-json", encoding="utf-8")
            with self.assertRaisesRegex(RuntimeError, "Unable to load"):
                ProcessingState(path)
