import email
import unittest

from invoice_ingestion_worker.config import AttachmentRule
from invoice_ingestion_worker.mailbox import ImapMailbox


class MailboxTests(unittest.TestCase):
    def test_extracts_valid_pdf_attachment(self) -> None:
        message = email.message_from_bytes(
            b"Content-Type: multipart/mixed; boundary=x\r\n\r\n"
            b"--x\r\nContent-Type: text/plain\r\n\r\nhello\r\n"
            b"--x\r\nContent-Type: application/pdf; name=invoice.pdf\r\n"
            b"Content-Disposition: attachment; filename=invoice.pdf\r\n"
            b"Content-Transfer-Encoding: base64\r\n\r\nUERGRGF0YQ==\r\n--x--\r\n"
        )
        rule = AttachmentRule(
            name="pdf", minimum_size_bytes=1, maximum_size_bytes=100,
            allowed_mime_types=["application/pdf"], allowed_extensions=[".pdf"],
            subject_keywords=["invoice"],
        )

        attachments = ImapMailbox._extract_attachments("7", message, [rule])

        self.assertEqual(len(attachments), 1)
        self.assertEqual(attachments[0].filename, "invoice.pdf")
        self.assertEqual(attachments[0].content, b"PDFData")
