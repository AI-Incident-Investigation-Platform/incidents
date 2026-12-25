from collections.abc import Awaitable, Callable
from datetime import datetime
from typing import Literal
from uuid import UUID

import httpx
from aiip_kit.errors import DependencyUnavailableError
from pydantic import AwareDatetime, BaseModel, ConfigDict, TypeAdapter

from src.core.config import cfg
from src.core.projects.context_dto import ContextDeploymentDTO, ContextServiceDTO


class ContextService(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    project_id: UUID
    environment_id: UUID
    name: str
    external_names: list[str]
    created_at: AwareDatetime


class ContextDeployment(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    project_id: UUID
    environment_id: UUID
    service_id: UUID
    version: str
    deployed_at: AwareDatetime
    status: Literal["started", "succeeded", "failed", "rolled_back"]
    source: str


class ProjectContext(BaseModel):
    services: list[ContextService]
    deployments: list[ContextDeployment]


_ALERT_SERVICES = TypeAdapter(list[ContextService] | None)


class HttpProjectContextSource:
    def __init__(
        self,
        client: httpx.AsyncClient,
        projects_url: str,
        token: Callable[[], Awaitable[str]],
    ) -> None:
        self._client = client
        self._url = projects_url.rstrip("/")
        self._token = token

    async def alert_services(
        self,
        project_id: UUID,
        environment_id: UUID,
        service_ids: list[UUID],
        external_name: str | None,
    ) -> list[ContextServiceDTO] | None:
        try:
            response = await self._client.post(
                f"{self._url}/internal/v1/projects/{project_id}/alert-services",
                json={
                    "environment_id": str(environment_id),
                    "service_ids": [str(key) for key in service_ids],
                    "external_name": external_name,
                },
                headers={"Authorization": f"Bearer {await self._token()}"},
                timeout=cfg.projects.timeout,
            )
            response.raise_for_status()
            rows = _ALERT_SERVICES.validate_json(response.content)
        except httpx.HTTPError, ValueError:
            raise DependencyUnavailableError("projects") from None
        return None if rows is None else [ContextServiceDTO(**row.model_dump()) for row in rows]

    async def fetch(
        self,
        project_id: UUID,
        environment_id: UUID,
        service_ids: list[UUID],
        start: datetime,
        end: datetime,
    ) -> tuple[list[ContextServiceDTO], list[ContextDeploymentDTO]]:
        try:
            response = await self._client.get(
                f"{self._url}/internal/v1/projects/{project_id}/investigation-context",
                params={
                    "environment_id": str(environment_id),
                    "service_id": [str(service_id) for service_id in service_ids],
                    "from": start.isoformat(),
                    "to": end.isoformat(),
                },
                headers={"Authorization": f"Bearer {await self._token()}"},
                timeout=cfg.projects.timeout,
            )
            response.raise_for_status()
            context = ProjectContext.model_validate(response.json())
        except httpx.HTTPError, ValueError:
            raise DependencyUnavailableError("projects") from None
        return (
            [ContextServiceDTO(**item.model_dump()) for item in context.services],
            [ContextDeploymentDTO(**item.model_dump()) for item in context.deployments],
        )
