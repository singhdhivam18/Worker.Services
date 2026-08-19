from __future__ import annotations

import json
import os

from dataclasses import dataclass, field
from pathlib import Path
#from config import filtering

# =============================================================
# ATTACHMENT RULE
# =============================================================

@dataclass(frozen=True)
class AttachmentRule:
    """
    Defines the acceptance criteria for invoice attachments.

    An attachment is accepted only when:
        - its extension is allowed
        - its MIME type is allowed
        - its size is within the configured range
        - its email subject matches one of the keywords
    """

    name: str

    minimum_size_bytes: int

    maximum_size_bytes: int

    allowed_mime_types: list[str] = field(
        default_factory=list
    )

    allowed_extensions: list[str] = field(
        default_factory=list
    )

    subject_keywords: list[str] = field(
        default_factory=list
    )

@dataclass(frozen=True)
class FilteringConfig:
    """
    Invoice email and attachment filtering configuration.
    """

    attachment_rules: list[AttachmentRule] = field(
        default_factory=list
    )

    allowed_sender_domains: list[str] = field(
        default_factory=list
    )

@dataclass(frozen=True)
class MailboxConfig:
    host: str
    username: str
    password: str

    port: int = 993

    folder: str = "INBOX"

    use_ssl: bool = True

    mark_seen_after_success: bool = True

@dataclass(frozen=True)
class AzureBlobConfig:
    account_name: str

    account_key: str

    container: str

    endpoint_suffix: str = "core.windows.net"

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
class WorkerConfig:

    mailbox: MailboxConfig

    azure_blob: AzureBlobConfig

    rabbitmq: RabbitMqConfig

    filtering: FilteringConfig

    poll_interval_seconds: int = 60

    state_file: Path = Path(
        "data/ingestion-state.json"
    )

    log_level: str = "INFO"

    @classmethod
    def from_file(cls,path: str | Path,) -> "WorkerConfig":

        config_path = Path(path)

        if not config_path.exists():

            raise FileNotFoundError(
                f"Configuration file not found: "
                f"{config_path}"
            )

        try:

            data = json.loads(
                config_path.read_text(
                    encoding="utf-8"
                )
            )

        except json.JSONDecodeError as exc:

            raise ValueError(
                f"Invalid JSON configuration: "
                f"{config_path}"
            ) from exc

        if not isinstance(data, dict):

            raise ValueError(
                "Configuration root must be an object."
            )

        def value(
            section: str,
            name: str,
            default=None,
        ):

            env_name = (
                f"INVOICE_"
                f"{section.upper()}_"
                f"{name.upper()}"
            )

            if env_name in os.environ:

                return os.environ[
                    env_name
                ]

            section_data = data.get(
                section,
                {},
            )

            if not isinstance(
                section_data,
                dict,
            ):

                raise ValueError(
                    f"Configuration section "
                    f"'{section}' must be an object."
                )

            return section_data.get(
                name,
                default,
            )

        def boolean(section: str,name: str,default: bool,) -> bool:

            raw = value(
                section,
                name,
                default,
            )

            text = str(
                raw
            ).strip().lower()

            if text not in {
                "true",
                "false",
                "1",
                "0",
                "yes",
                "no",
            }:

                raise ValueError(
                    f"{section}.{name} must be "
                    f"a boolean."
                )

            return text in {
                "true",
                "1",
                "yes",
            }
        def integer(
            section: str,
            name: str,
            default: int,
        ) -> int:

            raw = value(
                section,
                name,
                default,
            )

            try:

                return int(raw)

            except (
                TypeError,
                ValueError,
            ) as exc:

                raise ValueError(
                    f"{section}.{name} must be "
                    f"an integer."
                ) from exc

        filtering_data = data.get(
            "filtering",
            {},
        )

        if not isinstance(
            filtering_data,
            dict,
        ):

            raise ValueError(
                "filtering must be an object."
            )

        allowed_sender_domains = []

        for item in filtering_data.get(
            "allowed_sender_domains",
            [],
        ):

            domain = str(
                item
            ).strip().lower()

            if domain.startswith("@"):
                domain = domain[1:]

            if domain:
                allowed_sender_domains.append(
                    domain
                )
        raw_rules = filtering_data.get(
            "attachment_rules",
            [],
        )

        if not isinstance(
            raw_rules,
            list,
        ):

            raise ValueError(
                "filtering.attachment_rules "
                "must be an array."
            )

        attachment_rules: list[
            AttachmentRule
        ] = []

        for index, raw_rule in enumerate(
            raw_rules,
            start=1,
        ):

            if not isinstance(
                raw_rule,
                dict,
            ):

                raise ValueError(
                    "Each attachment rule must "
                    "be an object."
                )

            rule_name = str(
                raw_rule.get(
                    "name",
                    f"rule_{index}",
                )
            ).strip()

            if not rule_name:

                raise ValueError(
                    f"Attachment rule #{index} "
                    f"must have a name."
                )

            try:

                minimum_size = int(
                    raw_rule.get(
                        "minimum_size_bytes",
                        0,
                    )
                )

                maximum_size = int(
                    raw_rule.get(
                        "maximum_size_bytes",
                        0,
                    )
                )

            except (
                TypeError,
                ValueError,
            ) as exc:

                raise ValueError(
                    f"Invalid size configuration "
                    f"for attachment rule "
                    f"'{rule_name}'."
                ) from exc

            mime_types = []

            for item in raw_rule.get(
                "allowed_mime_types",
                [],
            ):

                mime_type = str(
                    item
                ).strip().lower()

                if mime_type:
                    mime_types.append(
                        mime_type
                    )

            extensions = []

            for item in raw_rule.get(
                "allowed_extensions",
                [],
            ):

                extension = str(
                    item
                ).strip().lower()

                if extension:

                    if not extension.startswith(
                        "."
                    ):

                        extension = (
                            "."
                            + extension
                        )

                    extensions.append(
                        extension
                    )

            subject_keywords = []

            for item in raw_rule.get(
                "subject_keywords",
                [],
            ):

                keyword = str(
                    item
                ).strip().lower()

                if keyword:

                    subject_keywords.append(
                        keyword
                    )

            attachment_rules.append(
                AttachmentRule(
                    name=rule_name,
                    minimum_size_bytes=minimum_size,
                    maximum_size_bytes=maximum_size,
                    allowed_mime_types=mime_types,
                    allowed_extensions=extensions,
                    subject_keywords=subject_keywords,
                )
            )

        filtering_config = FilteringConfig(
            attachment_rules=attachment_rules,
            allowed_sender_domains=allowed_sender_domains,
        )

        worker = data.get(
            "worker",
            {},
        )

        if not isinstance(
            worker,
            dict,
        ):

            raise ValueError(
                "worker must be an object."
            )

        try:

            poll_interval_seconds = int(
                worker.get(
                    "poll_interval_seconds",
                    60,
                )
            )

        except (
            TypeError,
            ValueError,
        ) as exc:

            raise ValueError(
                "worker.poll_interval_seconds "
                "must be an integer."
            ) from exc

        state_file = Path(
            worker.get(
                "state_file",
                "data/ingestion-state.json",
            )
        )
        logging_config = data.get(
            "logging",
            {},
        )

        if not isinstance(
            logging_config,
            dict,
        ):

            raise ValueError(
                "logging must be an object."
            )

        log_level = str(
            logging_config.get(
                "level",
                "INFO",
            )
        ).strip().upper()

        config = cls(

            mailbox=MailboxConfig(

                host=str(
                    value(
                        "mailbox",
                        "host",
                        "",
                    )
                ).strip(),

                username=str(
                    value(
                        "mailbox",
                        "username",
                        "",
                    )
                ).strip(),

                password=str(
                    value(
                        "mailbox",
                        "password",
                        "",
                    )
                ),

                port=integer(
                    "mailbox",
                    "port",
                    993,
                ),

                folder=str(
                    value(
                        "mailbox",
                        "folder",
                        "INBOX",
                    )
                ).strip(),

                use_ssl=boolean(
                    "mailbox",
                    "use_ssl",
                    True,
                ),

                mark_seen_after_success=boolean(
                    "mailbox",
                    "mark_seen_after_success",
                    True,
                ),
            ),

            azure_blob=AzureBlobConfig(

                account_name=str(
                    value(
                        "azure_blob",
                        "account_name",
                        "",
                    )
                ).strip(),

                account_key=str(
                    value(
                        "azure_blob",
                        "account_key",
                        "",
                    )
                ),

                container=str(
                    value(
                        "azure_blob",
                        "container",
                        "",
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

            rabbitmq=RabbitMqConfig(

                host=str(
                    value(
                        "rabbitmq",
                        "host",
                        "",
                    )
                ).strip(),

                username=str(
                    value(
                        "rabbitmq",
                        "username",
                        "",
                    )
                ),

                password=str(
                    value(
                        "rabbitmq",
                        "password",
                        "",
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

            filtering=filtering_config,

            poll_interval_seconds=(
                poll_interval_seconds
            ),

            state_file=state_file,

            log_level=log_level,
        )

        return config


    def validate(self) -> None:

        missing = []

        required_values = [

            (
                "mailbox.host",
                self.mailbox.host,
            ),

            (
                "mailbox.username",
                self.mailbox.username,
            ),

            (
                "mailbox.password",
                self.mailbox.password,
            ),

            (
                "azure_blob.account_name",
                self.azure_blob.account_name,
            ),

            (
                "azure_blob.account_key",
                self.azure_blob.account_key,
            ),

            (
                "azure_blob.container",
                self.azure_blob.container,
            ),

            (
                "rabbitmq.host",
                self.rabbitmq.host,
            ),

            (
                "rabbitmq.username",
                self.rabbitmq.username,
            ),

            (
                "rabbitmq.password",
                self.rabbitmq.password,
            ),
        ]

        for name, current_value in (
            required_values
        ):

            if not current_value:
                missing.append(name)

        if missing:

            raise ValueError(
                "Missing required configuration: "
                + ", ".join(missing)
            )

        self._validate_port(
            "mailbox.port",
            self.mailbox.port,
        )

        self._validate_port(
            "rabbitmq.port",
            self.rabbitmq.port,
        )

        if self.poll_interval_seconds <= 0:

            raise ValueError(
                "worker.poll_interval_seconds "
                "must be greater than zero."
            )

        if not self.mailbox.folder:

            raise ValueError(
                "mailbox.folder cannot be empty."
            )

        if not self.azure_blob.endpoint_suffix:

            raise ValueError(
                "azure_blob.endpoint_suffix "
                "cannot be empty."
            )

        if not self.rabbitmq.queue:

            raise ValueError(
                "rabbitmq.queue cannot be empty."
            )

        # -----------------------------------------------------
        # Filtering validation
        # -----------------------------------------------------

        if not self.filtering.attachment_rules:

            raise ValueError(
                "At least one filtering.attachment_rules "
                "entry is required."
            )

        for rule in self.filtering.attachment_rules:

            if rule.minimum_size_bytes < 0:

                raise ValueError(
                    f"Attachment rule '{rule.name}' "
                    f"has an invalid minimum size."
                )

            if rule.maximum_size_bytes <= 0:

                raise ValueError(
                    f"Attachment rule '{rule.name}' "
                    f"has an invalid maximum size."
                )

            if (
                rule.minimum_size_bytes
                > rule.maximum_size_bytes
            ):

                raise ValueError(
                    f"Attachment rule '{rule.name}' "
                    f"minimum size cannot be greater "
                    f"than maximum size."
                )

            if not rule.allowed_extensions:

                raise ValueError(
                    f"Attachment rule '{rule.name}' "
                    f"must contain at least one "
                    f"allowed extension."
                )

            if not rule.allowed_mime_types:

                raise ValueError(
                    f"Attachment rule '{rule.name}' "
                    f"must contain at least one "
                    f"allowed MIME type."
                )

            if not rule.subject_keywords:

                raise ValueError(
                    f"Attachment rule '{rule.name}' "
                    f"must contain at least one "
                    f"subject keyword."
                )

            for extension in (
                rule.allowed_extensions
            ):

                if not extension.startswith(
                    "."
                ):

                    raise ValueError(
                        f"Attachment rule "
                        f"'{rule.name}' contains "
                        f"invalid extension: "
                        f"{extension}"
                    )

        valid_log_levels = {
            "DEBUG",
            "INFO",
            "WARNING",
            "ERROR",
            "CRITICAL",
        }

        if self.log_level not in valid_log_levels:

            raise ValueError(
                f"Invalid log level: "
                f"{self.log_level}"
            )

    # =========================================================
    # PORT VALIDATION
    # =========================================================

    @staticmethod
    def _validate_port(name: str,port: int,) -> None:
        if not 1 <= port <= 65535:
            raise ValueError(
                f"{name} must be between "
                f"1 and 65535."
            )