from collections.abc import Awaitable, Callable
from typing import Literal, Protocol
from uuid import UUID

import httpx
from aiip_kit.errors import DependencyUnavailableError
from pydantic import AwareDatetime, BaseModel, ValidationError

from src.core.config import cfg


class DeploymentReceiptStatus(BaseModel):
    """Статус квитанции выкатки во внутреннем контуре `projects`."""

    receipt_id: UUID
    project_id: UUID
    status: Literal["stored", "duplicate", "rejected"]
    created_at: AwareDatetime


class ProjectReceipts(Protocol):
    """Источник статуса квитанции выкатки по `receipt_id`."""

    async def fetch(self, receipt_id: UUID) -> DeploymentReceiptStatus | None: ...


class HttpProjectReceipts:
    """Квитанции выкаток: `GET /internal/v1/ingest/receipts/{id}` у `projects`."""

    def __init__(
        self,
        client: httpx.AsyncClient,
        projects_url: str,
        token: Callable[[], Awaitable[str]],
    ) -> None:
        self._client = client
        self._url = projects_url.rstrip("/")
        self._token = token

    async def fetch(self, receipt_id: UUID) -> DeploymentReceiptStatus | None:
        """Статус по `receipt_id`; нет квитанции — `None`.

        Raises:
            DependencyUnavailableError: `projects` недоступен или ответил не по контракту.
        """
        try:
            response = await self._client.get(
                f"{self._url}/internal/v1/ingest/receipts/{receipt_id}",
                headers={"Authorization": f"Bearer {await self._token()}"},
                timeout=cfg.projects.timeout,
            )
            if response.status_code == 404:
                return None
            response.raise_for_status()
            return DeploymentReceiptStatus.model_validate(response.json())
        except (httpx.HTTPError, ValidationError) as exc:
            raise DependencyUnavailableError("projects") from exc
