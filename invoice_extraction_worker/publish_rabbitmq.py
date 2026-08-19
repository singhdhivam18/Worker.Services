from __future__ import annotations

import json
import logging
import socket
import ssl
import struct
from dataclasses import dataclass

from .config import RabbitMqConfig


LOG = logging.getLogger("invoice_extraction.rabbitmq")

FRAME_METHOD = 1
FRAME_HEADER = 2
FRAME_BODY = 3
FRAME_END = 0xCE


class RabbitMqPublisher:
    """
    Publishes invoice extraction completion events to RabbitMQ.

    Uses the default RabbitMQ exchange ("") and publishes directly
    to the configured completion queue using the queue name as
    the routing key.
    """

    def __init__(
        self,
        config: RabbitMqConfig,
        completion_queue: str = "invoice.extraction.completed",
    ):
        self.config = config
        self.completion_queue = completion_queue

        self.sock: socket.socket | None = None
        self.channel = 1
        self.frame_max = 131072

    def __enter__(self) -> "RabbitMqPublisher":
        self.connect()
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()

    def connect(self) -> None:
        if self.sock is not None:
            return

        try:
            raw_socket = socket.create_connection(
                (self.config.host, self.config.port),
                timeout=20,
            )

            if self.config.use_ssl:
                self.sock = ssl.create_default_context().wrap_socket(
                    raw_socket,
                    server_hostname=self.config.host,
                )
            else:
                self.sock = raw_socket

            self.sock.settimeout(30)

            # AMQP 0-9-1 protocol header
            self.sock.sendall(
                b"AMQP\x00\x00\x09\x01"
            )

            self._handshake()

            LOG.info(
                "rabbitmq_publisher_connected queue=%s",
                self.completion_queue,
            )

        except Exception:
            self.close()
            raise

    def publish(
        self,
        payload: dict,
    ) -> None:
        if self.sock is None:
            self.connect()

        if not isinstance(payload, dict):
            raise ValueError(
                "RabbitMQ publish payload must be a JSON object."
            )

        body = json.dumps(
            payload,
            ensure_ascii=False,
        ).encode("utf-8")

        publish_args = (
            struct.pack(">H", 0)
            + self._shortstr("")
            + self._shortstr(self.completion_queue)
            + b"\x00"
        )

        self._method(
            60,
            40,
            publish_args,
        )
        header_payload = (
            struct.pack(
                ">HHQH",
                60,
                0,
                len(body),
                0,
            )
        )

        self._frame(
            FRAME_HEADER,
            self.channel,
            header_payload,
        )

        self._frame(
            FRAME_BODY,
            self.channel,
            body,
        )

        LOG.info(
            "rabbitmq_message_published "
            "queue=%s correlation_id=%s",
            self.completion_queue,
            payload.get("correlation_id"),
        )

    def close(self) -> None:
        if self.sock is None:
            return

        try:
            self._method(
                20,
                40,
                struct.pack(">H", 0)
                + self._shortstr("")
                + struct.pack(">HH", 0, 0),
            )
        except Exception:
            pass

        try:
            self.sock.close()
        except OSError:
            pass

        self.sock = None
    """AMQP handshake"""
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
            self._table(
                {
                    "product": "invoice-extraction-publisher",
                    "platform": "Python stdlib",
                }
            )
            + self._shortstr("PLAIN")
            + self._longstr(credentials)
            + self._shortstr("en_US")
        )

        self._method(
            10,
            11,
            response,
        )

        _, _, tune = self._read_method()
        self._expect(tune, 10, 30)

        server_channel_max, server_frame_max, heartbeat = struct.unpack(
            ">HIH",
            tune[4:12],
        )

        # RabbitMQ rejected channel_max=0 in your previous connection.
        # This worker uses only channel 1.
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

        # Open channel 1
        self._method(
            20,
            10,
            self._shortstr(""),
        )

        _, _, channel_opened = self._read_method()
        self._expect(
            channel_opened,
            20,
            11,
        )
    """AMQP frame helpers"""
    def _method(
        self,
        class_id: int,
        method_id: int,
        args: bytes,
    ) -> None:
        if class_id == 10:
            channel = 0
        else:
            channel = self.channel

        payload = (
            struct.pack(
                ">HH",
                class_id,
                method_id,
            )
            + args
        )

        self._frame(
            FRAME_METHOD,
            channel,
            payload,
        )

    def _frame(
        self,
        frame_type: int,
        channel: int,
        payload: bytes,
    ) -> None:
        if self.sock is None:
            raise RuntimeError(
                "RabbitMQ socket is not connected."
            )

        if (
            self.frame_max
            and len(payload) > self.frame_max
        ):
            raise ValueError(
                "AMQP frame exceeds negotiated frame_max."
            )

        frame = (
            struct.pack(
                ">BHI",
                frame_type,
                channel,
                len(payload),
            )
            + payload
            + bytes([FRAME_END])
        )

        self.sock.sendall(frame)

    def _read_method(self):
        while True:
            frame_type, channel, payload = self._read_frame()

            if frame_type == FRAME_METHOD:
                if len(payload) < 4:
                    raise RuntimeError(
                        "Invalid AMQP method frame."
                    )

                return (
                    frame_type,
                    channel,
                    payload,
                )

            if frame_type != 8:
                raise RuntimeError(
                    f"Unexpected AMQP frame type="
                    f"{frame_type} channel={channel}"
                )

    def _read_frame(self):
        header = self._read_exact(7)

        frame_type, channel, size = struct.unpack(
            ">BHI",
            header,
        )

        payload = self._read_exact(size)

        frame_end = self._read_exact(1)

        if frame_end != bytes([FRAME_END]):
            raise RuntimeError(
                "Invalid AMQP frame terminator."
            )

        return (
            frame_type,
            channel,
            payload,
        )

    def _read_exact(
        self,
        length: int,
    ) -> bytes:
        if self.sock is None:
            raise RuntimeError(
                "RabbitMQ socket is not connected."
            )

        data = bytearray()

        while len(data) < length:
            chunk = self.sock.recv(
                length - len(data)
            )

            if not chunk:
                raise ConnectionError(
                    "RabbitMQ closed the connection."
                )

            data.extend(chunk)

        return bytes(data)

    """AMQP encoding helpers"""
    @staticmethod
    def _expect(
        payload: bytes,
        class_id: int,
        method_id: int,
    ) -> None:
        if (
            len(payload) < 4
            or struct.unpack(
                ">HH",
                payload[:4],
            ) != (class_id, method_id)
        ):
            raise RuntimeError(
                "Unexpected AMQP response; "
                f"expected {(class_id, method_id)}"
            )

    @staticmethod
    def _shortstr(
        value: str | bytes,
    ) -> bytes:
        raw = (
            value
            if isinstance(value, bytes)
            else value.encode("utf-8")
        )

        if len(raw) > 255:
            raise ValueError(
                "AMQP short string is too long."
            )

        return bytes([len(raw)]) + raw

    @staticmethod
    def _longstr(
        raw: bytes,
    ) -> bytes:
        return (
            struct.pack(">I", len(raw))
            + raw
        )

    @classmethod
    def _table(
        cls,
        values: dict[str, str],
    ) -> bytes:
        body = b"".join(
            cls._shortstr(key)
            + b"S"
            + cls._longstr(value.encode())
            for key, value in values.items()
        )

        return (
            struct.pack(">I", len(body))
            + body
        )