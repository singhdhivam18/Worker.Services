from __future__ import annotations

import email
import imaplib
import logging
import ssl

from dataclasses import dataclass
from datetime import datetime, timezone
from email.header import decode_header, make_header
from email.utils import parseaddr, parsedate_to_datetime
from pathlib import Path

from .config import MailboxConfig, WorkerConfig


LOG = logging.getLogger("invoice_ingestion.mailbox")

# Network timeout.
IMAP_TIMEOUT_SECONDS = 30

"""Data Models"""
@dataclass
class Attachment:
    uid: str
    part_id: str
    filename: str
    content_type: str
    content: bytes


@dataclass
class Mail:
    uid: str
    message_id: str
    sender: str
    subject: str
    received_at: datetime
    attachments: list[Attachment]

"""IMAP MAil box"""
class ImapMailbox:

    def __init__(self, config: MailboxConfig):
        self.config = config
        self.client: (
            imaplib.IMAP4
            | imaplib.IMAP4_SSL
            | None
        ) = None

    #context manager
    def __enter__(self) -> "ImapMailbox":
        self.connect()
        return self

    def __exit__(
        self,
        exc_type,
        exc_value,
        traceback,
    ):
        self.close()
    #connect
    def connect(self) -> None:

        if not self.config.host:
            raise ValueError(
                "IMAP host is empty"
            )

        if not self.config.username:
            raise ValueError(
                "IMAP username is empty"
            )

        if not self.config.password:
            raise ValueError(
                "IMAP password/App Password is empty"
            )

        LOG.info(
            "Connecting to IMAP server host=%s port=%s",
            self.config.host,
            self.config.port,
        )

        try:

            if self.config.use_ssl:

                self.client = (
                    imaplib.IMAP4_SSL(
                        self.config.host,
                        self.config.port,
                        timeout=IMAP_TIMEOUT_SECONDS,
                        ssl_context=(
                            ssl.create_default_context()
                        ),
                    )
                )

            else:

                self.client = imaplib.IMAP4(
                    self.config.host,
                    self.config.port,
                    timeout=IMAP_TIMEOUT_SECONDS,
                )

            LOG.info(
                "IMAP TCP connection established"
            )
            """ Authentication"""

            try:

                self.client.login(
                    self.config.username,
                    self.config.password,
                )

            except imaplib.IMAP4.error as exc:

                LOG.error(
                    "IMAP authentication failed "
                    "for user=%s",
                    self.config.username,
                )

                raise RuntimeError(
                    "IMAP authentication failed. "
                    "For Gmail, verify that you are "
                    "using a Google App Password, "
                    "not the normal Gmail password."
                ) from exc

            LOG.info(
                "IMAP authentication successful"
            )
            #select The mail box
            status, data = self.client.select(
                self.config.folder
            )

            if status != "OK":

                raise RuntimeError(
                    "Unable to select mailbox folder: "
                    f"{self.config.folder}; "
                    f"response={data!r}"
                )

            LOG.info(
                "IMAP mailbox selected folder=%s",
                self.config.folder,
            )

        except (
            OSError,
            TimeoutError,
        ) as exc:

            self.close()

            raise RuntimeError(
                "Unable to connect to IMAP server "
                f"{self.config.host}:{self.config.port}"
            ) from exc

    """close"""
    def close(self) -> None:

        if self.client is None:
            return

        try:

            self.client.close()

        except (
            imaplib.IMAP4.error,
            OSError,
        ):
            pass

        try:

            self.client.logout()

        except (
            imaplib.IMAP4.error,
            OSError,
        ):
            pass

        self.client = None

        LOG.info(
            "IMAP connection closed"
        )

    # =========================================================
    # SEARCH UNREAD INVOICE EMAILS
    # =========================================================

    def unread_invoices(self,filtering: WorkerConfig,) -> list[Mail]:
        if self.client is None:
            raise RuntimeError(
                "IMAP mailbox is not connected"
            )

        search_criteria = (
            self._build_imap_search(
                filtering
            )
        )

        LOG.info(
            "IMAP search criteria: %s",
            search_criteria,
        )

        try:

            status, data = self.client.uid(
                "search",
                None,
                search_criteria,
            )

        except (
            imaplib.IMAP4.error,
            OSError,
            TimeoutError,
        ) as exc:

            raise RuntimeError(
                "Unable to search mailbox"
            ) from exc

        if status != "OK":

            raise RuntimeError(
                "Unable to search mailbox: "
                f"{data!r}"
            )

        uids = (
            data[0].split()
            if data and data[0]
            else []
        )

        LOG.info(
            "Candidate emails discovered count=%d",
            len(uids),
        )

        results: list[Mail] = []

        for uid_bytes in uids:

            uid = uid_bytes.decode(
                "ascii",
                errors="replace",
            )

            try:

                status, data = self.client.uid(
                    "fetch",
                    uid,
                    "(BODY.PEEK[HEADER.FIELDS "
                    "(FROM SUBJECT DATE MESSAGE-ID)])",
                )

                if status != "OK":

                    LOG.warning(
                        "Unable to fetch headers uid=%s",
                        uid,
                    )

                    continue

                raw_headers = None

                for item in data:

                    if isinstance(item, tuple):

                        raw_headers = item[1]
                        break

                if not raw_headers:
                    continue

                header = (
                    email.message_from_bytes(
                        raw_headers
                    )
                )

                sender = parseaddr(
                    header.get(
                        "From",
                        "",
                    )
                )[1].lower()

                subject = (
                    self._decode_header(
                        header.get(
                            "Subject",
                            "",
                        )
                    )
                )

                LOG.info(
                    "Checking candidate "
                    "uid=%s sender=%s subject=%s",
                    uid,
                    sender,
                    subject,
                )
                #Application-level email/rule filtering
                matching_rules = (
                    self._matching_attachment_rules(
                        sender,
                        subject,
                        filtering,
                    )
                )

                if not matching_rules:

                    LOG.info(
                        "Email rejected by "
                        "application filter uid=%s",
                        uid,
                    )

                    continue
                #Fetch complete email
                LOG.info(
                    "Invoice candidate accepted "
                    "uid=%s - fetching complete email",
                    uid,
                )

                mail = self._read_mail(
                    uid,
                    filtering,
                )

                if mail is not None:

                    results.append(mail)

            except Exception:

                LOG.exception(
                    "Failed to process email uid=%s",
                    uid,
                )

        LOG.info(
            "Invoice emails accepted count=%d",
            len(results),
        )

        return results

    """BUILD IMAP SEARCH"""
    def _build_imap_search(self,filtering: WorkerConfig) -> str:
        """Build server-side IMAP search."""
        criteria = [
            "UNSEEN"
        ]

        keywords: list[str] = []

        for rule in (
            filtering.filtering.attachment_rules
        ):

            for keyword in rule.subject_keywords:

                keyword = keyword.strip()

                if not keyword:
                    continue

                existing_keywords = {
                    existing.lower()
                    for existing in keywords
                }

                if keyword.lower() not in (
                    existing_keywords
                ):

                    keywords.append(
                        keyword
                    )

        if keywords:

            if len(keywords) == 1:

                criteria.extend(
                    [
                        "SUBJECT",
                        f'"{keywords[0]}"',
                    ]
                )

            else:

                subject_search = [
                    "SUBJECT",
                    f'"{keywords[-1]}"',
                ]

                for keyword in reversed(
                    keywords[:-1]
                ):

                    subject_search = [
                        "OR",
                        "SUBJECT",
                        f'"{keyword}"',
                        *subject_search,
                    ]

                criteria.extend(
                    subject_search
                )

        return " ".join(criteria)

    """MATCH ATTACHMENT RULES"""
    @staticmethod
    def _matching_attachment_rules(sender: str,subject: str,filtering: WorkerConfig) -> list:
        """Attachment-level matching is performed separately."""

        filtering_config = filtering.filtering

        allowed_domains = {
            item.strip().lower()
            for item in (
                filtering_config.allowed_sender_domains
            )
            if item.strip()
        }

        if allowed_domains:

            domain = (
                sender.rsplit("@", 1)[-1].lower()
                if "@" in sender
                else ""
            )

            if domain not in allowed_domains:

                LOG.info(
                    "Email rejected: sender domain "
                    "'%s' is not allowed. sender=%s",
                    domain,
                    sender,
                )

                return []
            
        #check of the subject matching
        subject_lower = subject.lower()

        matching_rules = []

        for rule in (
            filtering_config.attachment_rules
        ):

            if rule.subject_keywords:

                subject_matches = any(
                    keyword.lower() in subject_lower
                    for keyword
                    in rule.subject_keywords
                )

                if not subject_matches:
                    continue

            matching_rules.append(
                rule
            )

        if not matching_rules:

            LOG.info(
                "Email rejected: no attachment "
                "rule matched subject=%s",
                subject,
            )

        return matching_rules
    """Read complete mail"""

    def _read_mail(
        self,
        uid: str,
        filtering: WorkerConfig,
    ) -> Mail | None:

        LOG.info(
            "Fetching complete email uid=%s",
            uid,
        )

        status, message_data = (
            self.client.uid(
                "fetch",
                uid,
                "(RFC822)",
            )
        )

        if status != "OK":

            LOG.warning(
                "Unable to fetch email uid=%s",
                uid,
            )

            return None

        raw_message = None

        for item in message_data:

            if isinstance(item, tuple):

                raw_message = item[1]
                break

        if not raw_message:

            LOG.warning(
                "Email has no message body uid=%s",
                uid,
            )

            return None

        message = (
            email.message_from_bytes(
                raw_message
            )
        )

        sender = parseaddr(
            message.get(
                "From",
                "",
            )
        )[1].lower()

        subject = self._decode_header(
            message.get(
                "Subject",
                "",
            )
        )

        message_id = (
            message.get(
                "Message-ID"
            )
            or f"imap:{uid}"
        )

        received_at = (
            self._get_received_time(
                message
            )
        )
        matching_rules = (
            self._matching_attachment_rules(
                sender,
                subject,
                filtering,
            )
        )

        if not matching_rules:

            LOG.info(
                "Email rejected during final "
                "validation uid=%s",
                uid,
            )

            return None

        attachments = (
            self._extract_attachments(
                uid,
                message,
                matching_rules,
            )
        )

        if not attachments:

            LOG.info(
                "No supported invoice attachments "
                "uid=%s",
                uid,
            )

            return None

        LOG.info(
            "Invoice email accepted "
            "uid=%s attachments=%d",
            uid,
            len(attachments),
        )

        return Mail(
            uid=uid,
            message_id=message_id,
            sender=sender,
            subject=subject,
            received_at=received_at,
            attachments=attachments,
        )

    # =========================================================
    # EXTRACT ATTACHMENTS
    # =========================================================

    @staticmethod
    def _extract_attachments(
        uid: str,
        message,
        matching_rules: list,
    ) -> list[Attachment]:
        """
        Extract attachments that satisfy at least
        one matching AttachmentRule.

        Validation:
            - extension
            - MIME type
            - minimum size
            - maximum size
        """

        attachments: list[Attachment] = []

        # -----------------------------------------------------
        # Walk MIME parts
        # -----------------------------------------------------

        for part_index, part in enumerate(
            message.walk()
        ):

            filename = part.get_filename()

            if not filename:
                continue

            # -------------------------------------------------
            # Decode filename
            # -------------------------------------------------

            try:

                filename = str(
                    make_header(
                        decode_header(
                            filename
                        )
                    )
                )

            except Exception:

                LOG.warning(
                    "Unable to decode attachment "
                    "filename uid=%s part=%s",
                    uid,
                    part_index,
                )

                continue

            safe_filename = Path(
                filename
            ).name

            if not safe_filename:
                continue

            extension = (
                Path(
                    safe_filename
                ).suffix.lower()
            )

            content_type = (
                part.get_content_type()
                .strip()
                .lower()
            )

            try:

                content = part.get_payload(
                    decode=True
                )

            except Exception:

                LOG.exception(
                    "Unable to decode attachment "
                    "uid=%s filename=%s",
                    uid,
                    safe_filename,
                )

                continue

            if not content:

                LOG.warning(
                    "Attachment has no content "
                    "uid=%s filename=%s",
                    uid,
                    safe_filename,
                )

                continue

            file_size = len(
                content
            )

            LOG.debug(
                "Evaluating attachment "
                "uid=%s filename=%s "
                "mime=%s extension=%s size=%d",
                uid,
                safe_filename,
                content_type,
                extension,
                file_size,
            )

            # -------------------------------------------------
            # Test against all matching rules
            # -------------------------------------------------

            accepted_rule = None

            for rule in matching_rules:

                # ---------------------------------------------
                # Extension
                # ---------------------------------------------

                allowed_extensions = {
                    item.strip().lower()
                    for item
                    in rule.allowed_extensions
                    if item.strip()
                }

                if (
                    allowed_extensions
                    and extension
                    not in allowed_extensions
                ):

                    LOG.debug(
                        "Attachment rejected by "
                        "extension rule=%s "
                        "filename=%s extension=%s",
                        rule.name,
                        safe_filename,
                        extension,
                    )

                    continue

                # ---------------------------------------------
                # MIME type
                # ---------------------------------------------

                allowed_mime_types = {
                    item.strip().lower()
                    for item
                    in rule.allowed_mime_types
                    if item.strip()
                }

                if (
                    allowed_mime_types
                    and content_type
                    not in allowed_mime_types
                ):

                    LOG.debug(
                        "Attachment rejected by "
                        "MIME rule=%s "
                        "filename=%s mime=%s",
                        rule.name,
                        safe_filename,
                        content_type,
                    )

                    continue

                """Minimize size"""

                if (
                    file_size
                    < rule.minimum_size_bytes
                ):

                    LOG.info(
                        "Attachment rejected: "
                        "below minimum size "
                        "rule=%s filename=%s "
                        "size=%d minimum=%d",
                        rule.name,
                        safe_filename,
                        file_size,
                        rule.minimum_size_bytes,
                    )

                    continue

                """maximize size"""
                if (
                    file_size
                    > rule.maximum_size_bytes
                ):

                    LOG.info(
                        "Attachment rejected: "
                        "above maximum size "
                        "rule=%s filename=%s "
                        "size=%d maximum=%d",
                        rule.name,
                        safe_filename,
                        file_size,
                        rule.maximum_size_bytes,
                    )

                    continue

                """Rule accepted"""
                accepted_rule = rule
                break

            """No rule accepted attachment"""
            if accepted_rule is None:

                LOG.info(
                    "Attachment rejected by all rules "
                    "uid=%s filename=%s",
                    uid,
                    safe_filename,
                )

                continue
            """Attachment accepted"""
            attachment = Attachment(
                uid=uid,
                part_id=str(part_index),
                filename=safe_filename,
                content_type=content_type,
                content=content,
            )

            attachments.append(
                attachment
            )

            LOG.info(
                "Invoice attachment accepted "
                "uid=%s "
                "rule=%s "
                "filename=%s "
                "size=%d "
                "mime=%s "
                "extension=%s",
                uid,
                accepted_rule.name,
                safe_filename,
                file_size,
                content_type,
                extension,
            )

        return attachments
    """Header decoder"""
    @staticmethod
    def _decode_header(value: str,) -> str:

        try:
            return str(
                make_header(
                    decode_header(
                        value
                    )
                )
            )

        except Exception:

            return value
    """EMAIL DATE"""
    @staticmethod
    def _get_received_time(message,) -> datetime:

        date_value = message.get(
            "Date"
        )

        if not date_value:

            return datetime.now(
                timezone.utc
            )

        try:

            received = (
                parsedate_to_datetime(
                    date_value
                )
            )

            if received.tzinfo is None:

                received = (
                    received.replace(
                        tzinfo=timezone.utc
                    )
                )

            return received.astimezone(
                timezone.utc
            )

        except (
            TypeError,
            ValueError,
        ):

            return datetime.now(
                timezone.utc
            )
    """Mark email seen"""
    def mark_seen(
        self,
        uid: str,
    ) -> None:

        if self.client is None:

            raise RuntimeError(
                "IMAP mailbox is not connected"
            )

        status, data = (
            self.client.uid(
                "store",
                uid,
                "+FLAGS",
                "\\Seen",
            )
        )

        if status != "OK":

            raise RuntimeError(
                "Unable to mark email as seen "
                f"uid={uid}; response={data!r}"
            )

        LOG.info(
            "Email marked as seen uid=%s",
            uid,
        )

