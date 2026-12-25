from uuid import UUID

import httpx

from src.core.projects.catalog import ProjectsCatalog


class FakeCatalog:
    """Пропускает любые идентификаторы и запоминает вызовы для проверок."""

    def __init__(self, *, error: Exception | None = None) -> None:
        self.calls: list[tuple[UUID, UUID, list[UUID]]] = []
        self._error = error

    async def validate(
        self,
        project_id: UUID,
        environment_id: UUID,
        service_ids: list[UUID],
        authorization: str,
    ) -> dict[UUID, str]:
        self.calls.append((project_id, environment_id, list(service_ids)))
        if self._error is not None:
            raise self._error
        return dict.fromkeys(service_ids, "svc")


class CatalogTransport:
    """Заглушка каталога projects с постраничными окружениями и сервисами."""

    def __init__(
        self,
        environments: list[UUID],
        services: list[tuple[UUID, UUID]],
        *,
        status: int = 200,
    ) -> None:
        self.environments = environments
        self.services = services
        self.status = status
        self.name = "svc"

    def handler(self, request: httpx.Request) -> httpx.Response:
        if self.status != 200:
            return httpx.Response(self.status)
        if request.url.path.endswith("/environments"):
            return httpx.Response(
                200,
                json={
                    "items": [{"id": str(item)} for item in self.environments],
                    "page": 1,
                    "pages": 1,
                },
            )
        assert request.url.path.endswith("/services")
        return httpx.Response(
            200,
            json={
                "items": [
                    {
                        "id": str(service_id),
                        "project_id": request.url.path.split("/")[-2],
                        "environment_id": str(environment_id),
                        "name": self.name,
                        "external_names": [],
                        "description": "",
                        "repository_url": None,
                        "health_url": None,
                        "created_at": "2026-01-01T00:00:00Z",
                    }
                    for service_id, environment_id in self.services
                ],
                "page": 1,
                "per_page": 100,
                "total": len(self.services),
                "pages": 1,
            },
        )

    def client(self) -> ProjectsCatalog:
        return ProjectsCatalog(
            httpx.AsyncClient(transport=httpx.MockTransport(self.handler)), "http://projects"
        )
