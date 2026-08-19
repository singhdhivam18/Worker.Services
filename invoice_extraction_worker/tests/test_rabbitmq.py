import unittest

from invoice_extraction_worker.read_rabbitmq import ExtractionMessage, RabbitMqReader


class RabbitMqMessageTests(unittest.TestCase):
    def test_accepts_requested_message_contract(self) -> None:
        message = ExtractionMessage.from_body(b'{"correlation_id":"c1","provider_type":"IMAP","blob_file_path":"invoices/2026/08/16/doc/a.pdf"}', 12)
        self.assertEqual(message.provider_type, "IMAP")
        self.assertEqual(message.delivery_tag, 12)

    def test_accepts_current_ingestion_message_aliases(self) -> None:
        message = ExtractionMessage.from_body(b'{"correlation_id":"c1","source":"IMAP","blob_name":"invoices/2026/08/16/doc/a.pdf"}', 12)
        self.assertEqual(message.blob_url, "invoices/2026/08/16/doc/a.pdf")

    def test_shortstr_encodes_amqp_value(self) -> None:
        self.assertEqual(RabbitMqReader._shortstr("ok"), b"\x02ok")
