import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from urllib.parse import urlparse
from uuid import uuid7

import pytest
import pytest_asyncio
from aiip_kit.access.checker import FakeAccessChecker
from aiip_kit.access.model import Principal
from aiip_kit.errors import DependencyUnavailableError
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from src.api.incidents.dto import CreateIncidentDTO
from src.core.db.models import Incident, IncidentService, outbox
from src.core.db.uow import UnitOfWork
from tests.support.catalog import CatalogTransport
from tests.support.projects import incident_service


@pytest_asyncio.fixture
async def sessions() -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    url = os.environ.get("AIIP_TEST_DATABASE_URL")
    if not url:
        pytest.skip("AIIP_TEST_DATABASE_URL is required")
    if not urlparse(url).path.lstrip("/").startswith("incidents_test"):
        raise RuntimeError("Integration test requires an incidents_test database")
    engine = create_async_engine(url)
    try:
        yield async_sessionmaker(engine, expire_on_commit=False)
    finally:
        await engine.dispose()


def principal_for(project_id, user_id) -> tuple[Principal, FakeAccessChecker]:
    principal = Principal(user_id=user_id, session_id=uuid7())
    access = FakeAccessChecker()
    access.allow(project_id, user_id, "project.read", "incident.manage")
    return principal, access


def body_for(project_id, environment_id, service_ids) -> CreateIncidentDTO:
    return CreateIncidentDTO(
        title="Ошибка каталога",
        project_id=project_id,
        environment_id=environment_id,
        service_ids=service_ids,
        severity="high",
        detected_at=datetime.now(UTC),
    )


@pytest.mark.asyncio
@pytest.mark.case(id="INC-MAN-007")
@pytest.mark.parametrize(
    "kind", ["foreign_environment", "foreign_service", "other_environment", "projects_down"]
)
async def test_create_rejects_catalog_mismatch_without_side_effects(
    sessions: async_sessionmaker[AsyncSession], kind: str
) -> None:
    project_id, own_environment, own_service, foreign_environment = (uuid7() for _ in range(4))
    environments = [own_environment]
    services = [(own_service, own_environment)]
    transport_status = 200
    environment_id, service_ids = own_environment, [own_service]
    match kind:
        case "foreign_environment":
            environment_id, service_ids = foreign_environment, []
        case "foreign_service":
            service_ids = [uuid7()]
        case "other_environment":
            services = [(own_service, foreign_environment)]
        case "projects_down":
            transport_status = 500

    transport = CatalogTransport(environments, services, status=transport_status)
    principal, access = principal_for(project_id, uuid7())
    async with sessions() as uow_session:
        uow = UnitOfWork(uow_session)
        service = incident_service(uow, access, catalog=transport.client())
        if kind == "projects_down":
            with pytest.raises(DependencyUnavailableError):
                await service.create(
                    principal, body_for(project_id, environment_id, service_ids), "Bearer test"
                )
        else:
            with pytest.raises(ValueError):
                await service.create(
                    principal, body_for(project_id, environment_id, service_ids), "Bearer test"
                )
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(Incident)) == 0
        assert await session.scalar(select(func.count()).select_from(outbox)) == 0


@pytest.mark.asyncio
@pytest.mark.case(id="INC-MAN-008")
async def test_create_accepts_owned_environment_and_services(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    project_id, environment_id, service_id, other_environment_service = (uuid7() for _ in range(4))
    transport = CatalogTransport(
        [environment_id],
        [(service_id, environment_id), (other_environment_service, uuid7())],
    )
    principal, access = principal_for(project_id, uuid7())
    async with sessions() as uow_session:
        uow = UnitOfWork(uow_session)
        service = incident_service(uow, access, catalog=transport.client())
        view = await service.create(
            principal,
            body_for(project_id, environment_id, [service_id]),
            "Bearer test-session",
        )
        transport.status = 503
        same = await service.patch(
            principal, view.id, {"service_ids": [service_id]}, view.version, "Bearer test-session"
        )
        assert same == view
        transport.status = 200
        transport.name = "renamed"
        added = uuid7()
        transport.services.append((added, environment_id))
        await service.patch(
            principal,
            view.id,
            {"service_ids": [service_id, added]},
            view.version,
            "Bearer test-session",
        )
    assert view.service_ids == [service_id]
    async with sessions() as session:
        links = await session.scalars(select(IncidentService))
        assert {link.service_id: link.name_snapshot for link in links} == {
            service_id: "svc",
            added: "renamed",
        }
