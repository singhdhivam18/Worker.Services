import struct
import unittest
from unittest.mock import Mock

from invoice_ingestion_worker.config import RabbitMqConfig
from invoice_ingestion_worker.rabbitmq import FRAME_BODY, FRAME_END, RabbitMqClient


class RabbitMqFrameTests(unittest.TestCase):
    def test_short_string_and_field_table_encoding(self) -> None:
        self.assertEqual(RabbitMqClient._shortstr("ok"), b"\x02ok")
        self.assertEqual(RabbitMqClient._table({"product": "worker"})[:4], struct.pack(">I", 19))

    def test_frame_has_protocol_header_and_terminator(self) -> None:
        client = RabbitMqClient(RabbitMqConfig("host", "user", "pass"))
        client.sock = Mock()
        client._frame(FRAME_BODY, 1, b"{}")

        client.sock.sendall.assert_called_once_with(
            struct.pack(">BHI", FRAME_BODY, 1, 2) + b"{}" + bytes([FRAME_END])
        )
