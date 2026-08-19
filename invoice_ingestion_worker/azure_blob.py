from __future__ import annotations

import logging

from azure.core.exceptions import AzureError, ResourceExistsError
from azure.storage.blob import BlobServiceClient
from azure.storage.blob import ContentSettings

from .config import AzureBlobConfig


LOG = logging.getLogger("invoice_ingestion.azure")


class AzureBlobClient:
    def __init__(
        self,
        config: AzureBlobConfig,
    ):
        self.config = config

        self._validate_configuration()

        self.service_client = (
            BlobServiceClient(
                account_url=(
                    f"https://"
                    f"{self.config.account_name}"
                    f".blob."
                    f"{self.config.endpoint_suffix}"
                ),
                credential=self.config.account_key,
            )
        )

        self.container_client = (
            self.service_client.get_container_client(
                self.config.container
            )
        )

        self._container_ready = False

        LOG.info(
            "Azure Blob client initialized "
            "account=%s container=%s",
            self.config.account_name,
            self.config.container,
        )

    def _validate_configuration(self) -> None:

        if not self.config.account_name:
            raise ValueError(
                "Azure storage account name is required."
            )

        if not self.config.account_key:
            raise ValueError(
                "Azure storage account key is required."
            )

        if not self.config.container:
            raise ValueError(
                "Azure blob container is required."
            )

        if not self.config.endpoint_suffix:
            raise ValueError(
                "Azure endpoint suffix is required."
            )
    def ensure_container(self) -> None:

        if self._container_ready:
            return

        try:

            self.container_client.create_container()

            LOG.info(
                "Azure container created "
                "container=%s",
                self.config.container,
            )

        except ResourceExistsError:

            LOG.info(
                "Azure container already exists "
                "container=%s",
                self.config.container,
            )

        except AzureError as exc:

            LOG.exception(
                "Azure container initialization failed "
                "container=%s",
                self.config.container,
            )

            raise RuntimeError(
                "Unable to initialize Azure Blob container."
            ) from exc

        self._container_ready = True

    def upload(
        self,
        blob_name: str,
        content: bytes,
        content_type: str,
    ) -> str:

        if not blob_name:
            raise ValueError(
                "Blob name cannot be empty."
            )

        if content is None:
            raise ValueError(
                "Blob content cannot be None."
            )

        self.ensure_container()
        blob_name = "/".join(
            part
            for part in blob_name.split("/")
            if part not in ("", ".", "..")
        )

        LOG.info(
            "Uploading invoice to Azure "
            "blob=%s size=%d",
            blob_name,
            len(content),
        )

        try:

            blob_client = (
                self.container_client.get_blob_client(
                    blob_name
                )
            )

            blob_client.upload_blob(
                content,
                blob_type="BlockBlob",
                overwrite=False,
                content_settings=ContentSettings(
                    content_type=(
                        content_type
                        or "application/octet-stream"
                    )
                ),
            )

        except ResourceExistsError:

            LOG.info(
                "Azure blob already exists "
                "blob=%s",
                blob_name,
            )

        except AzureError as exc:

            LOG.exception(
                "Azure Blob upload failed "
                "blob=%s",
                blob_name,
            )

            raise RuntimeError(
                f"Azure Blob upload failed for "
                f"{blob_name}"
            ) from exc

        blob_url = blob_client.url

        LOG.info(
            "azure_blob_upload_success "
            "url=%s",
            blob_url,
        )

        return blob_url
