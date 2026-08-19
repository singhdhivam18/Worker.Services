from __future__ import annotations

import logging
import socket
import ssl
import struct

from .config import RabbitMqConfig


LOG = logging.getLogger(
    "invoice_ingestion.rabbitmq"
)


# ============================================================
# AMQP frame types
# ============================================================

FRAME_METHOD = 1
FRAME_HEADER = 2
FRAME_BODY = 3
FRAME_HEARTBEAT = 8

FRAME_END = 0xCE


class RabbitMqClient:
    """
    Minimal AMQP 0-9-1 RabbitMQ publisher implemented using
    Python standard-library networking.

    Responsibilities:
        - Connect to RabbitMQ.
        - Authenticate using SASL PLAIN.
        - Negotiate connection parameters.
        - Open AMQP channel.
        - Declare durable queue.
        - Publish persistent JSON messages.

    This implementation intentionally does not use pika
    or another third-party AMQP client.
    """

    def __init__(
        self,
        config: RabbitMqConfig,
    ):
        self.config = config

        self.sock: socket.socket | None = None

        self.channel = 1

        self.frame_max = 131072

        self.channel_max = 0

        self.heartbeat = 0

    # ========================================================
    # Context manager
    # ========================================================

    def __enter__(
        self,
    ) -> "RabbitMqClient":

        self.connect()

        return self

    def __exit__(
        self,
        exc_type,
        exc_value,
        traceback,
    ) -> None:

        self.close()

    # ========================================================
    # Connection
    # ========================================================

    def connect(self) -> None:

        if self.sock is not None:
            return

        LOG.info(
            "rabbitmq_connecting host=%s port=%s",
            self.config.host,
            self.config.port,
        )

        try:

            raw_socket = socket.create_connection(
                (
                    self.config.host,
                    self.config.port,
                ),
                timeout=20,
            )

            LOG.info(
                "rabbitmq_tcp_connected host=%s port=%s",
                self.config.host,
                self.config.port,
            )

            if self.config.use_ssl:

                context = (
                    ssl.create_default_context()
                )

                self.sock = (
                    context.wrap_socket(
                        raw_socket,
                        server_hostname=self.config.host,
                    )
                )

            else:

                self.sock = raw_socket

            self.sock.settimeout(30)

            # ------------------------------------------------
            # AMQP protocol header
            # ------------------------------------------------

            self.sock.sendall(
                b"AMQP\x00\x00\x09\x01"
            )

            # ------------------------------------------------
            # Perform AMQP handshake
            # ------------------------------------------------

            self._perform_handshake()

            LOG.info(
                "rabbitmq_connected host=%s port=%s "
                "vhost=%s queue=%s",
                self.config.host,
                self.config.port,
                self.config.virtual_host,
                self.config.queue,
            )

        except Exception:

            self.close()

            raise

    # ========================================================
    # AMQP handshake
    # ========================================================

    def _perform_handshake(self) -> None:

        # ====================================================
        # 1. connection.start
        # ====================================================

        _, _, method = self._read_method()

        self._expect(
            method,
            10,
            10,
        )

        # ----------------------------------------------------
        # connection.start-ok
        # ----------------------------------------------------

        client_properties = self._table(
            {
                "product": "invoice-ingestion-worker",
                "platform": "Python stdlib",
            }
        )

        mechanisms = self._shortstr(
            "PLAIN"
        )

        credentials = (
            b"\x00"
            + self.config.username.encode("utf-8")
            + b"\x00"
            + self.config.password.encode("utf-8")
        )

        response = (
            client_properties
            + mechanisms
            + self._longstr(credentials)
            + self._shortstr("en_US")
        )

        self._method(
            10,
            11,
            response,
        )

        # ====================================================
        # 2. connection.tune
        # ====================================================

        _, _, method = self._read_method()

        self._expect(
            method,
            10,
            30,
        )

        if len(method) < 12:

            raise RuntimeError(
                "Invalid connection.tune response"
            )

        (
            server_channel_max,
            server_frame_max,
            server_heartbeat,
        ) = struct.unpack(
            ">HIH",
            method[4:12],
        )

        LOG.debug(
            "rabbitmq_tune_received "
            "channel_max=%s frame_max=%s heartbeat=%s",
            server_channel_max,
            server_frame_max,
            server_heartbeat,
        )

        # ----------------------------------------------------
        # Select negotiated values
        # ----------------------------------------------------

        if server_channel_max == 0:
            self.channel_max = 0
        else:
            self.channel_max = server_channel_max

        if server_frame_max == 0:

            self.frame_max = 131072

        else:

            self.frame_max = server_frame_max

        self.heartbeat = server_heartbeat

        # ----------------------------------------------------
        # connection.tune-ok
        #
        # IMPORTANT:
        #
        # ONLY these three values belong here:
        #
        # channel-max
        # frame-max
        # heartbeat
        #
        # virtual_host DOES NOT belong here.
        # ----------------------------------------------------

        tune_ok = struct.pack(
            ">HIH",
            self.channel_max,
            self.frame_max,
            self.heartbeat,
        )

        self._method(
            10,
            31,
            tune_ok,
        )

        # ====================================================
        # 3. connection.open
        # ====================================================

        open_payload = (
            self._shortstr(
                self.config.virtual_host
            )
            + self._shortstr("")
            + b"\x00"
        )

        self._method(
            10,
            40,
            open_payload,
        )

        # ----------------------------------------------------
        # connection.open-ok
        # ----------------------------------------------------

        _, _, method = self._read_method()

        self._expect(
            method,
            10,
            41,
        )

        LOG.debug(
            "rabbitmq_connection_opened"
        )

        self._method(
            20,
            10,
            self._shortstr(""),
        )

        _, _, method = self._read_method()

        self._expect(
            method,
            20,
            11,
        )

        LOG.debug(
            "rabbitmq_channel_opened channel=%s",
            self.channel,
        )

        queue_name = (
            self.config.queue.encode("utf-8")
        )

        
        queue_flags = b"\x02"

        queue_declare_payload = (
            b"\x00\x00"
            + self._shortstr(queue_name)
            + queue_flags
            + self._table({})
        )

        self._method(
            50,
            10,
            queue_declare_payload,
        )

        _, _, method = self._read_method()

        self._expect(
            method,
            50,
            11,
        )

        LOG.info(
            "rabbitmq_queue_ready queue=%s",
            self.config.queue,
        )
    """Publish"""
    def publish(
        self,
        body: bytes,
        message_id: str,
        correlation_id: str,
    ) -> None:

        if self.sock is None:

            raise RuntimeError(
                "RabbitMQ client is not connected"
            )

        if not body:

            raise ValueError(
                "RabbitMQ message body cannot be empty"
            )

        if not message_id:

            raise ValueError(
                "RabbitMQ message_id is required"
            )

        if not correlation_id:

            raise ValueError(
                "RabbitMQ correlation_id is required"
            )

        try:

            publish_payload = (
                b"\x00\x00"
                + self._shortstr("")
                + self._shortstr(
                    self.config.queue
                )
                + b"\x00"
            )

            self._method(
                60,
                40,
                publish_payload,
            )

            property_flags = 0x9480

            properties = (
                    struct.pack(
                        ">H",
                        property_flags,
                    )
                    +
                    self._shortstr(
                        "application/json"
                    )
                    +
                    b"\x02"
                    +
                    self._shortstr(
                        correlation_id
                    )
                    +
                    self._shortstr(
                        message_id
                    )
                )
            """content header"""
            header_payload = (
                struct.pack(
                    ">HHQ",
                    60,
                    0,
                    len(body),
                )
                + properties
            )

            self._frame(
                FRAME_HEADER,
                self.channel,
                header_payload,
            )
            """Message body"""
            self._frame(
                FRAME_BODY,
                self.channel,
                body,
            )

            LOG.info(
                "rabbitmq_publish_success "
                "message_id=%s "
                "correlation_id=%s "
                "queue=%s "
                "size=%s",
                message_id,
                correlation_id,
                self.config.queue,
                len(body),
            )

        except (
            OSError,
            socket.timeout,
            ssl.SSLError,
        ) as exc:

            raise RuntimeError(
                "RabbitMQ publish failed"
            ) from exc
    """close"""
    def close(self) -> None:

        if self.sock is None:
            return

        try:

            if self.channel:

                self._method(
                    20,
                    40,
                    (
                        struct.pack(
                            ">H",
                            0,
                        )
                        + self._shortstr("")
                        + struct.pack(
                            ">HH",
                            0,
                            0,
                        )
                    ),
                )

        except Exception:
            pass

        try:

            self.sock.close()

        except OSError:
            pass

        self.sock = None

        LOG.debug(
            "rabbitmq_connection_closed"
        )
    """AMQP method frame"""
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
    """AMQP frame writer"""
    def _frame(
        self,
        frame_type: int,
        channel: int,
        payload: bytes,
    ) -> None:

        if self.sock is None:

            raise RuntimeError(
                "RabbitMQ socket is not connected"
            )

        frame_size = len(payload)

        if (
            self.frame_max
            and frame_size > self.frame_max
        ):

            raise ValueError(
                "AMQP frame exceeds negotiated "
                f"frame_max={self.frame_max}, "
                f"payload_size={frame_size}"
            )

        header = struct.pack(
            ">BHI",
            frame_type,
            channel,
            frame_size,
        )

        self.sock.sendall(
            header
            + payload
            + bytes([FRAME_END])
        )

    """AMQP method reader"""

    def _read_method(self):

        while True:

            header = self._read_exact(7)

            (
                frame_type,
                channel,
                size,
            ) = struct.unpack(
                ">BHI",
                header,
            )

            payload = self._read_exact(
                size
            )

            end = self._read_exact(1)

            if end != bytes([FRAME_END]):

                raise RuntimeError(
                    "Invalid AMQP frame terminator"
                )
            """Method frame"""
            if frame_type == FRAME_METHOD:

                if len(payload) < 4:

                    raise RuntimeError(
                        "Invalid AMQP method frame"
                    )

                return (
                    frame_type,
                    channel,
                    payload,
                )
            """ Heartbeat frame"""
            if frame_type == FRAME_HEARTBEAT:

                continue
            """Unexpected frame"""
            raise RuntimeError(
                "Unexpected AMQP frame received: "
                f"type={frame_type} "
                f"channel={channel}"
            )
    """Read the exratcted """
    def _read_exact(
        self,
        length: int,
    ) -> bytes:

        if self.sock is None:

            raise RuntimeError(
                "RabbitMQ socket is not connected"
            )

        data = bytearray()

        while len(data) < length:

            chunk = self.sock.recv(
                length - len(data)
            )

            if not chunk:

                raise ConnectionError(
                    "RabbitMQ closed the connection"
                )

            data.extend(chunk)

        return bytes(data)
    """Validate AMQP method"""
    @staticmethod
    def _expect(
        payload: bytes,
        class_id: int,
        method_id: int,
    ) -> None:

        if len(payload) < 4:

            raise RuntimeError(
                "Invalid AMQP method response"
            )

        actual = struct.unpack(
            ">HH",
            payload[:4],
        )

        expected = (
            class_id,
            method_id,
        )

        if actual != expected:
            #RabbitMQ connection.close
            if actual == (10, 50):

                reply_code = 0
                reply_text = ""

                if len(payload) >= 6:

                    reply_code = struct.unpack(
                        ">H",
                        payload[4:6],
                    )[0]

                    offset = 6

                    try:

                        text_length = payload[offset]

                        offset += 1

                        reply_text = payload[
                            offset:
                            offset + text_length
                        ].decode(
                            "utf-8",
                            errors="replace",
                        )

                    except Exception:

                        pass

                raise RuntimeError(
                    "RabbitMQ closed the connection: "
                    f"reply_code={reply_code}, "
                    f"reply_text={reply_text!r}"
                )

            raise RuntimeError(
                "Unexpected AMQP server response: "
                f"expected={expected} "
                f"actual={actual}"
            )
    """AMQP short string"""
    @staticmethod
    def _shortstr(
        value: str | bytes,
    ) -> bytes:

        if isinstance(value, bytes):

            raw = value

        else:

            raw = value.encode(
                "utf-8"
            )

        if len(raw) > 255:

            raise ValueError(
                "AMQP short string is too long"
            )

        return (
            bytes([len(raw)])
            + raw
        )

    """AMQP long string """
    @staticmethod
    def _longstr(
        raw: bytes,
    ) -> bytes:

        return (
            struct.pack(
                ">I",
                len(raw),
            )
            + raw
        )
    """AMQP field table"""
    @staticmethod
    def _table(
        values: dict[str, str],
    ) -> bytes:

        payload = b""

        for key, value in values.items():

            payload += (
                RabbitMqClient._shortstr(
                    key
                )
            )

            payload += b"S"

            payload += (
                RabbitMqClient._longstr(
                    value.encode("utf-8")
                )
            )

        return (
            struct.pack(
                ">I",
                len(payload),
            )
            + payload
        )
