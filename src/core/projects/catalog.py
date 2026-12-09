from typing import Protocol
from uuid import UUID

import httpx
from aiip_kit.errors import DependencyUnavailableError
from pydantic import BaseModel

from src.core.errors import InvalidRequestError


class IncidentCatalog(Protocol):
    """Проверка принадлежности окружения и сервисов проекту."""

    async def validate(
        self,
        project_id: UUID,
        environment_id: UUID,
        service_ids: list[UUID],
        authorization: str,
    ) -> None: ...


class CatalogEnvironment(BaseModel):
    id: UUID


class EnvironmentsPage(BaseModel):
    items: list[CatalogEnvironment]
    page: int
    pages: int


class CatalogService(BaseModel):
    id: UUID
    project_id: UUID
    environment_id: UUID


class ServicesPage(BaseModel):
    items: list[CatalogService]
    page: int
    pages: int


class ProjectsCatalog:
    """Проверка принадлежности окружений и сервисов проекту через каталог projects."""

    def __init__(self, client: httpx.AsyncClient, projects_url: str) -> None:
        self._client = client
        self._url = projects_url.rstrip("/")

    async def validate(
        self,
        project_id: UUID,
        environment_id: UUID,
        service_ids: list[UUID],
        authorization: str,
    ) -> None:
        try:
            environments = await self._environment_ids(project_id, authorization)
            services = await self._services(project_id, authorization)
        except (httpx.HTTPError, ValueError) as exc:
            raise DependencyUnavailableError("projects") from exc
        if environment_id not in environments:
            raise InvalidRequestError("Окружение не принадлежит проекту")
        for service_id in dict.fromkeys(service_ids):
            service_environment = services.get(service_id)
            if service_environment is None:
                raise InvalidRequestError("Сервис не принадлежит проекту")
            if service_environment != environment_id:
                raise InvalidRequestError("Сервис принадлежит другому окружению")

    async def _environment_ids(self, project_id: UUID, authorization: str) -> set[UUID]:
        headers = {"Authorization": authorization}
        environments: set[UUID] = set()
        page = 1
        while True:
            response = await self._client.get(
                f"{self._url}/api/v1/projects/{project_id}/environments",
                params={"page": str(page), "per_page": "100"},
                headers=headers,
            )
            response.raise_for_status()
            parsed = EnvironmentsPage.model_validate(response.json())
            environments.update(item.id for item in parsed.items)
            if page >= parsed.pages:
                return environments
            page += 1

    async def _services(self, project_id: UUID, authorization: str) -> dict[UUID, UUID]:
        headers = {"Authorization": authorization}
        services: dict[UUID, UUID] = {}
        page = 1
        while True:
            response = await self._client.get(
                f"{self._url}/api/v1/projects/{project_id}/services",
                params={"page": str(page), "per_page": "100"},
                headers=headers,
            )
            response.raise_for_status()
            parsed = ServicesPage.model_validate(response.json())
            for item in parsed.items:
                services[item.id] = item.environment_id
            if page >= parsed.pages:
                return services
            page += 1
