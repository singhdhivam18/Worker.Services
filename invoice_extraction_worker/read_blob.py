from __future__ import annotations

import logging

from azure.core.exceptions import AzureError
from azure.storage.blob import BlobServiceClient, BlobClient, ContentSettings
from azure.core.exceptions import ResourceExistsError

from .config import AzureBlobConfig


LOG = logging.getLogger("invoice_extraction.azure")


class AzureBlobReader:
    """Downloads the blob directly from the URL received from RabbitMQ."""

    def __init__(self, config: AzureBlobConfig):
        self.config = config

    def download(self, blob_url: str) -> bytes:
        if not blob_url:
            raise ValueError("blob_url cannot be empty.")

        try:
            LOG.info("azure_blob_download_start url=%s", blob_url)

            blob_client = BlobClient.from_blob_url(
                blob_url=blob_url,
                credential=self.config.account_key,
            )

            content = blob_client.download_blob().readall()

        except AzureError as exc:
            raise RuntimeError(
                f"AZURE_READ: unable to download blob {blob_url}"
            ) from exc

        LOG.info(
            "azure_blob_download_success url=%s size=%d",
            blob_url,
            len(content),
        )

        return content

class AzureBlobJsonWriter:
    """Writes final extraction JSON only; it does not download or extract invoices."""

    def __init__(self, config: AzureBlobConfig):
        self.config = config
        self._container = BlobServiceClient(
            account_url=f"https://{config.account_name}.blob.{config.endpoint_suffix}",
            credential=config.account_key,
        ).get_container_client(config.container)

    def upload(self, blob_path: str, content: bytes) -> str:
        if not blob_path or not content:
            raise ValueError("Final JSON blob path and content are required.")
        try:
            client = self._container.get_blob_client(blob_path)
            client.upload_blob(content, blob_type="BlockBlob", overwrite=False, content_settings=ContentSettings(content_type="application/json"))
        except ResourceExistsError:
            LOG.info("azure_extraction_json_already_exists blob=%s", blob_path)
        except AzureError as exc:
            raise RuntimeError(f"AZURE_WRITE: unable to upload extraction JSON {blob_path}") from exc
        LOG.info("azure_extraction_json_upload_success blob=%s", blob_path)
        return client.url
