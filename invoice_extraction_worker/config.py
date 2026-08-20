from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv


load_dotenv()


@dataclass(frozen=True)
class RabbitMqConfig:
    host: str
    username: str
    password: str
    port: int = 5672
    virtual_host: str = "/"
    queue: str = "invoice.raw"
    use_ssl: bool = False


@dataclass(frozen=True)
class AzureBlobConfig:
    account_name: str
    account_key: str
    container: str
    endpoint_suffix: str = "core.windows.net"


@dataclass(frozen=True)
class AiModelConfig:
    mode: str = "mock"
    endpoint: str = ""
    model: str = "expense_rpt"
    document_type: str = "invoice"
    timeout_seconds: int = 120
    user_agent: str = "PostmanRuntime/7.45.0"


@dataclass(frozen=True)
class WorkerConfig:
    rabbitmq: RabbitMqConfig
    azure_blob: AzureBlobConfig
    ai_model: AiModelConfig
    poll_interval_seconds: int = 5
    state_file: Path = Path("data/extraction-state.json")
    log_level: str = "INFO"

    @classmethod
    def from_file(cls, path: str | Path) -> "WorkerConfig":
        config_path = Path(path)

        try:
            data = json.loads(
                config_path.read_text(encoding="utf-8")
            )
        except FileNotFoundError:
            raise FileNotFoundError(
                f"Configuration file not found: {config_path}"
            )
        except json.JSONDecodeError as exc:
            raise ValueError(
                f"Invalid JSON configuration: {config_path}"
            ) from exc

        if not isinstance(data, dict):
            raise ValueError(
                "Configuration root must be an object."
            )

        def section(name: str) -> dict:
            value = data.get(name, {})

            if not isinstance(value, dict):
                raise ValueError(
                    f"Configuration section '{name}' "
                    f"must be an object."
                )

            return value

        def value(
            section_name: str,
            name: str,
            default="",
        ):
            environment_name = (
                f"INVOICE_EXTRACTION_"
                f"{section_name.upper()}_"
                f"{name.upper()}"
            )

            return os.environ.get(
                environment_name,
                section(section_name).get(name, default),
            )

        def integer(
            section_name: str,
            name: str,
            default: int,
        ) -> int:
            try:
                return int(
                    value(
                        section_name,
                        name,
                        default,
                    )
                )
            except (TypeError, ValueError) as exc:
                raise ValueError(
                    f"{section_name}.{name} must be an integer."
                ) from exc

        def boolean(
            section_name: str,
            name: str,
            default: bool,
        ) -> bool:
            raw = str(
                value(
                    section_name,
                    name,
                    default,
                )
            ).strip().lower()

            if raw not in {
                "true",
                "false",
                "1",
                "0",
                "yes",
                "no",
            }:
                raise ValueError(
                    f"{section_name}.{name} must be a boolean."
                )

            return raw in {
                "true",
                "1",
                "yes",
            }

        worker = section("worker")
        logging_config = section("logging")

        return cls(
            rabbitmq=RabbitMqConfig(
                host=str(
                    value(
                        "rabbitmq",
                        "host",
                    )
                ).strip(),
                username=str(
                    value(
                        "rabbitmq",
                        "username",
                    )
                ).strip(),
                password=str(
                    value(
                        "rabbitmq",
                        "password",
                    )
                ),
                port=integer(
                    "rabbitmq",
                    "port",
                    5672,
                ),
                virtual_host=str(
                    value(
                        "rabbitmq",
                        "virtual_host",
                        "/",
                    )
                ),
                queue=str(
                    value(
                        "rabbitmq",
                        "queue",
                        "invoice.raw",
                    )
                ).strip(),
                use_ssl=boolean(
                    "rabbitmq",
                    "use_ssl",
                    False,
                ),
            ),

            azure_blob=AzureBlobConfig(
                account_name=str(
                    value(
                        "azure_blob",
                        "account_name",
                    )
                ).strip(),
                account_key=str(
                    value(
                        "azure_blob",
                        "account_key",
                    )
                ),
                container=str(
                    value(
                        "azure_blob",
                        "container",
                    )
                ).strip(),
                endpoint_suffix=str(
                    value(
                        "azure_blob",
                        "endpoint_suffix",
                        "core.windows.net",
                    )
                ).strip(),
            ),

            ai_model=AiModelConfig(
                mode=str(
                    value("ai_model", "mode", "mock")
                ).strip().lower(),

                endpoint=str(
                    value("ai_model", "endpoint", "")
                ).strip(),

                model=str(
                    value("ai_model", "model", "expense_rpt")
                ).strip(),

                document_type=str(
                    value("ai_model", "document_type", "invoice")
                ).strip(),

                timeout_seconds=integer(
                    "ai_model",
                    "timeout_seconds",
                    120,
                ),

                user_agent=str(
                    value(
                        "ai_model",
                        "user_agent",
                        "PostmanRuntime/7.45.0",
                    )
                ).strip(),
            ),


            poll_interval_seconds=integer(
                "worker",
                "poll_interval_seconds",
                5,
            ),

            state_file=Path(
                worker.get(
                    "state_file",
                    "data/extraction-state.json",
                )
            ),

            log_level=str(
                logging_config.get(
                    "level",
                    "INFO",
                )
            ).strip().upper(),
        )

    def validate(self) -> None:
        required = {
            "rabbitmq.host": self.rabbitmq.host,
            "rabbitmq.username": self.rabbitmq.username,
            "rabbitmq.password": self.rabbitmq.password,
            "azure_blob.account_name": (
                self.azure_blob.account_name
            ),
            "azure_blob.account_key": (
                self.azure_blob.account_key
            ),
            "azure_blob.container": (
                self.azure_blob.container
            ),
        }

        missing = [
            name
            for name, current in required.items()
            if not current
        ]

        if missing:
            raise ValueError(
                "Missing required configuration: "
                + ", ".join(missing)
            )

        if not 1 <= self.rabbitmq.port <= 65535:
            raise ValueError(
                "rabbitmq.port must be between "
                "1 and 65535."
            )

        if self.ai_model.mode not in {
            "mock",
            "api",
        }:
            raise ValueError(
                "ai_model.mode must be either "
                "'mock' or 'api'."
            )

        if self.ai_model.mode == "api":

            if not self.ai_model.endpoint:
                raise ValueError(
                    "ai_model.endpoint is required "
                    "in api mode."
                )

            if not self.ai_model.model:
                raise ValueError(
                    "ai_model.model is required "
                    "in api mode."
                )

            if not self.ai_model.document_type:
                raise ValueError(
                    "ai_model.document_type is required "
                    "in api mode."
                )

        if (
            self.ai_model.timeout_seconds <= 0
            or self.poll_interval_seconds <= 0
        ):
            raise ValueError(
                "Worker and AI timeouts must "
                "be greater than zero."
            )

        if self.log_level not in {
            "DEBUG",
            "INFO",
            "WARNING",
            "ERROR",
            "CRITICAL",
        }:
            raise ValueError(
                f"Invalid log level: {self.log_level}"
            )