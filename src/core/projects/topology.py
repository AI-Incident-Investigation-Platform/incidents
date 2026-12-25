from typing import Protocol
from uuid import UUID

import httpx
from aiip_kit.errors import DependencyUnavailableError
from pydantic import BaseModel, Field


class HealthCounts(BaseModel):
    healthy_services: int = Field(strict=True, ge=0)
    total_services: int = Field(strict=True, ge=0)


class ProjectTopology(Protocol):
    async def counts(
        self, project_id: UUID, environment_id: UUID | None, authorization: str
    ) -> tuple[int, int]: ...


class ProjectsTopology:
    def __init__(self, client: httpx.AsyncClient, projects_url: str) -> None:
        self._client = client
        self._url = projects_url.rstrip("/")

    async def counts(
        self, project_id: UUID, environment_id: UUID | None, authorization: str
    ) -> tuple[int, int]:
        params = {"environment_id": str(environment_id)} if environment_id is not None else {}
        try:
            response = await self._client.get(
                f"{self._url}/internal/v1/projects/{project_id}/health-counts",
                params=params,
                headers={"Authorization": authorization},
            )
            response.raise_for_status()
            counts = HealthCounts.model_validate_json(response.content)
        except (httpx.HTTPError, ValueError) as exc:
            raise DependencyUnavailableError("projects") from exc
        if counts.healthy_services > counts.total_services:
            raise DependencyUnavailableError("projects")
        return counts.healthy_services, counts.total_services
