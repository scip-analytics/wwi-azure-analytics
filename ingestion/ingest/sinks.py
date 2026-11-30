"""Where landed files go: the ADLS container in Azure, or a local folder for dry runs."""

from __future__ import annotations

from pathlib import Path
from typing import Any


class LocalSink:
    def __init__(self, root: Path) -> None:
        self.root = Path(root)

    def write(self, path: str, data: bytes) -> None:
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)

    def location(self, path: str) -> str:
        return str(self.root / path)


class BlobSink:
    """Writes to the ADLS Gen2 account through its Blob endpoint.

    The Blob API (Put Blob / Put Block List) reliably raises the BlobCreated event
    that the Data Factory storage event trigger listens for.
    """

    def __init__(self, account: str, container: str, credential: Any) -> None:
        from azure.storage.blob import BlobServiceClient

        service = BlobServiceClient(f"https://{account}.blob.core.windows.net", credential=credential)
        self._container = service.get_container_client(container)
        self._prefix = f"abfss://{container}@{account}.dfs.core.windows.net/"

    def write(self, path: str, data: bytes) -> None:
        self._container.upload_blob(name=path, data=data, overwrite=True)

    def location(self, path: str) -> str:
        return self._prefix + path
