from __future__ import annotations

import json
import logging
import socket
import ssl
import struct
from dataclasses import dataclass

from .config import RabbitMqConfig


LOG = logging.getLogger("invoice_extraction.rabbitmq")
FRAME_METHOD, FRAME_HEADER, FRAME_BODY, FRAME_HEARTBEAT, FRAME_END = 1, 2, 3, 8, 0xCE


@dataclass(frozen=True)
class ExtractionMessage:
    correlation_id: str
    provider_type: str
    blob_url: str
    delivery_tag: int

    @classmethod
    def from_body(cls, body: bytes, delivery_tag: int) -> "ExtractionMessage":
        try:
            payload = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError("RabbitMQ message must be UTF-8 JSON.") from exc
        if not isinstance(payload, dict):
            raise ValueError("RabbitMQ message JSON must be an object.")

        # Current ingestion events use source/blob_name; accept both contracts
        # without requiring a risky change to the existing publisher.
        correlation_id = str(payload.get("correlation_id", "")).strip()
        provider_type = str(payload.get("provider_type") or payload.get("source") or "").strip()
        blob_url = str(payload.get("blob_url")  or "").strip()
        if not correlation_id or not provider_type or not blob_url:
            raise ValueError("RabbitMQ message requires correlation_id, provider_type/source, and blob_url/blob_name.")
        return cls(correlation_id, provider_type, blob_url, delivery_tag)


class RabbitMqReader:
    """Minimal AMQP 0-9-1 basic.get consumer using standard-library sockets."""

    def __init__(self, config: RabbitMqConfig):
        self.config = config
        self.sock: socket.socket | None = None
        self.channel = 1
        self.frame_max = 131072

    def __enter__(self) -> "RabbitMqReader":
        self.connect()
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()

    def connect(self) -> None:
        if self.sock is not None:
            return
        try:
            raw_socket = socket.create_connection((self.config.host, self.config.port), timeout=20)
            self.sock = ssl.create_default_context().wrap_socket(raw_socket, server_hostname=self.config.host) if self.config.use_ssl else raw_socket
            self.sock.settimeout(30)
            self.sock.sendall(b"AMQP\x00\x00\x09\x01")
            self._handshake()
            LOG.info("rabbitmq_consumer_connected queue=%s", self.config.queue)
        except Exception:
            self.close()
            raise

    def receive(self) -> ExtractionMessage | None:
        """Get at most one message without acknowledging it."""
        self._method(60, 70, b"\x00\x00" + self._shortstr(self.config.queue) + b"\x00")
        _, _, payload = self._read_method()
        if payload[:4] == struct.pack(">HH", 60, 72):  # basic.get-empty
            return None
        self._expect(payload, 60, 71)
        delivery_tag, _redelivered = struct.unpack(">QB", payload[4:13])
        offset = 13
        _exchange, offset = self._read_shortstr(payload, offset)
        _routing_key, offset = self._read_shortstr(payload, offset)
        body_size = self._read_content_header()
        body = self._read_body(body_size)
        return ExtractionMessage.from_body(body, delivery_tag)

    def acknowledge(self, delivery_tag: int) -> None:
        self._method(60, 80, struct.pack(">Q", delivery_tag) + b"\x00")
        LOG.info("rabbitmq_message_acknowledged delivery_tag=%s", delivery_tag)

    def reject(self, delivery_tag: int, *, requeue: bool = True) -> None:
        self._method(60, 90, struct.pack(">Q", delivery_tag) + (b"\x01" if requeue else b"\x00"))

    def close(self) -> None:
        if self.sock is None:
            return
        try:
            self._method(20, 40, struct.pack(">H", 0) + self._shortstr("") + struct.pack(">HH", 0, 0))
        except Exception:
            pass
        try:
            self.sock.close()
        except OSError:
            pass
        self.sock = None

    def _handshake(self) -> None:
        _, _, start = self._read_method()
        self._expect(start, 10, 10)

        credentials = (
            b"\x00"
            + self.config.username.encode()
            + b"\x00"
            + self.config.password.encode()
        )

        response = (
            self._table({
                "product": "invoice-extraction-worker",
                "platform": "Python stdlib",
            })
            + self._shortstr("PLAIN")
            + self._longstr(credentials)
            + self._shortstr("en_US")
        )

        self._method(10, 11, response)

        _, _, tune = self._read_method()
        self._expect(tune, 10, 30)

        server_channel_max, server_frame_max, heartbeat = struct.unpack(
            ">HIH",
            tune[4:12],
        )

        # The worker only needs one channel.
        # RabbitMQ currently allows up to 2047.
        channel_max = server_channel_max or 2047

        self.frame_max = server_frame_max or self.frame_max

        self._method(
            10,
            31,
            struct.pack(
                ">HIH",
                channel_max,
                self.frame_max,
                heartbeat,
            ),
        )

        virtual_host = self.config.virtual_host or "/"

        self._method(
            10,
            40,
            self._shortstr(virtual_host)
            + self._shortstr("")
            + b"\x00",
        )

        _, _, opened = self._read_method()
        self._expect(opened, 10, 41)

        self._method(
            20,
            10,
            self._shortstr(""),
        )

        _, _, channel_opened = self._read_method()
        self._expect(channel_opened, 20, 11)

        queue_args = (
            b"\x00\x00"
            + self._shortstr(self.config.queue)
            + b"\x02"
            + self._table({})
        )

        self._method(50, 10, queue_args)

        _, _, declared = self._read_method()
        self._expect(declared, 50, 11)

        LOG.info(
            "rabbitmq_queue_ready queue=%s",
            self.config.queue,
        )
    def _read_content_header(self) -> int:
        frame_type, channel, payload = self._read_frame()
        if frame_type != FRAME_HEADER or channel != self.channel or len(payload) < 12:
            raise RuntimeError("Invalid AMQP content header.")
        class_id, _weight, body_size = struct.unpack(">HHQ", payload[:12])
        if class_id != 60:
            raise RuntimeError("Unexpected AMQP content class.")
        return body_size

    def _read_body(self, body_size: int) -> bytes:
        chunks = bytearray()
        while len(chunks) < body_size:
            frame_type, channel, payload = self._read_frame()
            if frame_type != FRAME_BODY or channel != self.channel:
                raise RuntimeError("Invalid AMQP content body frame.")
            chunks.extend(payload)
        if len(chunks) != body_size:
            raise RuntimeError("AMQP message body size mismatch.")
        return bytes(chunks)

    def _method(self, class_id: int, method_id: int, args: bytes) -> None:
        self._frame(FRAME_METHOD, 0 if class_id == 10 else self.channel, struct.pack(">HH", class_id, method_id) + args)

    def _frame(self, frame_type: int, channel: int, payload: bytes) -> None:
        if self.sock is None:
            raise RuntimeError("RabbitMQ socket is not connected.")
        if self.frame_max and len(payload) > self.frame_max:
            raise ValueError("AMQP frame exceeds negotiated frame_max.")
        self.sock.sendall(struct.pack(">BHI", frame_type, channel, len(payload)) + payload + bytes([FRAME_END]))

    def _read_method(self):
        while True:
            frame_type, channel, payload = self._read_frame()
            if frame_type == FRAME_METHOD:
                if len(payload) < 4:
                    raise RuntimeError("Invalid AMQP method frame.")
                return frame_type, channel, payload
            if frame_type != FRAME_HEARTBEAT:
                raise RuntimeError(f"Unexpected AMQP frame type={frame_type} channel={channel}")

    def _read_frame(self):
        frame_type, channel, size = struct.unpack(">BHI", self._read_exact(7))
        payload = self._read_exact(size)
        if self._read_exact(1) != bytes([FRAME_END]):
            raise RuntimeError("Invalid AMQP frame terminator.")
        return frame_type, channel, payload

    def _read_exact(self, length: int) -> bytes:
        if self.sock is None:
            raise RuntimeError("RabbitMQ socket is not connected.")
        data = bytearray()
        while len(data) < length:
            chunk = self.sock.recv(length - len(data))
            if not chunk:
                raise ConnectionError("RabbitMQ closed the connection.")
            data.extend(chunk)
        return bytes(data)

    @staticmethod
    def _expect(payload: bytes, class_id: int, method_id: int) -> None:
        if len(payload) < 4 or struct.unpack(">HH", payload[:4]) != (class_id, method_id):
            raise RuntimeError(f"Unexpected AMQP response; expected {(class_id, method_id)}")

    @staticmethod
    def _shortstr(value: str | bytes) -> bytes:
        raw = value if isinstance(value, bytes) else value.encode("utf-8")
        if len(raw) > 255:
            raise ValueError("AMQP short string is too long.")
        return bytes([len(raw)]) + raw

    @staticmethod
    def _read_shortstr(payload: bytes, offset: int) -> tuple[str, int]:
        if offset >= len(payload):
            raise RuntimeError("Invalid AMQP short string.")
        length = payload[offset]
        end = offset + 1 + length
        if end > len(payload):
            raise RuntimeError("Truncated AMQP short string.")
        return payload[offset + 1:end].decode("utf-8", errors="replace"), end

    @staticmethod
    def _longstr(raw: bytes) -> bytes:
        return struct.pack(">I", len(raw)) + raw

    @classmethod
    def _table(cls, values: dict[str, str]) -> bytes:
        body = b"".join(cls._shortstr(key) + b"S" + cls._longstr(value.encode()) for key, value in values.items())
        return struct.pack(">I", len(body)) + body
