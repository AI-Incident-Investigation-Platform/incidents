import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid7

import httpx
import pytest
import pytest_asyncio
from aiip_kit.access.checker import FakeAccessChecker
from aiip_kit.access.model import Principal
from sqlalchemy import event
from sqlalchemy.exc import TimeoutError as PoolTimeout
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from src.api.auth import BrowserAuth
from src.api.incidents.service import IncidentService
from src.api.investigations.service import InvestigationService
from src.api.reports.service import ReportService
from src.core.db.enums import TimelineMilestone
from src.core.db.models import Incident, Investigation, Review, TimelineEntry
from src.core.db.models import IncidentService as ServiceLink
from src.core.db.uow import UnitOfWork
from tests.support.app import app_with_dependencies
from tests.support.catalog import FakeCatalog
from tests.support.projects import incident_service


@pytest_asyncio.fixture
async def sessions() -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    engine = create_async_engine(os.environ["AIIP_TEST_DATABASE_URL"])
    try:
        yield async_sessionmaker(engine, expire_on_commit=False)
    finally:
        await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.case(id="INC-DB-005")
async def test_project_page_ties(sessions: async_sessionmaker[AsyncSession]) -> None:
    project, env = uuid7(), uuid7()
    now = datetime.now(UTC)
    ids = sorted(uuid7() for _ in range(3))
    runs = sorted(uuid7() for _ in range(3))
    async with sessions() as session:
        uow = UnitOfWork(session)
        for number, item_id in enumerate(ids, 1):
            session.add(
                Incident(
                    id=item_id,
                    project_id=project,
                    environment_id=env,
                    display_number=number,
                    title="Cursor",
                    severity="high",
                    source="manual",
                    detected_at=now,
                )
            )
        await session.flush()
        for run_id, item_id in zip(runs, ids, strict=True):
            session.add(
                Investigation(
                    id=run_id,
                    project_id=project,
                    incident_id=item_id,
                    attempt=1,
                    status="completed",
                    snapshot={},
                    created_at=now,
                )
            )
        await session.flush()
        services = [uuid7(), uuid7()]
        for service in services:
            session.add(ServiceLink(incident_id=ids[1], service_id=service, name_snapshot="test"))
        await session.flush()
        connection = await session.connection()
        statements: list[str] = []

        def capture(*args: object) -> None:
            statements.append(str(args[2]))

        event.listen(connection.sync_connection, "before_cursor_execute", capture)
        try:
            result = await uow.incidents.list_incidents(project, limit=3, severity_sort=True)
            assert len(statements) == 1
            assert [row.id for row in result] == ids[::-1]
            assert [set(row.service_ids) for row in result] == [set(), set(services), set()]
            filtered = await uow.incidents.list_incidents(project, limit=3, service_id=services[0])
            assert len(statements) == 2
            assert len(filtered) == 1 and set(filtered[0].service_ids) == set(services)
            access = FakeAccessChecker()
            principal = Principal(uuid7(), uuid7())
            access.allow(project, principal.user_id, "project.read")
            investigations = InvestigationService(uow, access)
            for size in (1, 3):
                statements.clear()
                attempts = await investigations.list_for_project(principal, project, limit=size)
                assert [item.id for item in attempts.items] == runs[::-1][:size]
                assert all(item.environment_id == env for item in attempts.items)
                assert len(statements) == 1
        finally:
            event.remove(connection.sync_connection, "before_cursor_execute", capture)
        for ascending, expected in ((True, ids[2]), (False, ids[0])):
            page = await uow.incidents.list_incidents(
                project, limit=2, ascending=ascending, before=(now, ids[1])
            )
            assert [item.id for item in page] == [expected]
        history = await uow.investigations.list_for_project(project, limit=2, before=(now, runs[1]))
        assert [(run.id, environment) for run, environment in history] == [(runs[0], env)]


@pytest.mark.asyncio
@pytest.mark.case(id="INC-DB-006")
async def test_pool_recovers_after_checkout_timeout() -> None:
    engine = create_async_engine(
        os.environ["AIIP_TEST_DATABASE_URL"], pool_size=1, max_overflow=0, pool_timeout=0.05
    )
    try:
        async with engine.connect(), AsyncSession(engine) as session:
            with pytest.raises(PoolTimeout):
                await UnitOfWork(session).incidents.list_incidents(uuid7(), limit=1)
        async with AsyncSession(engine) as session:
            assert await UnitOfWork(session).incidents.list_incidents(uuid7(), limit=1) == []
    finally:
        await engine.dispose()


async def seed_timeline(
    sessions: async_sessionmaker[AsyncSession], project_id: UUID
) -> tuple[UUID, UUID]:
    incident_id, run_id = uuid7(), uuid7()
    now = datetime.now(UTC)
    async with sessions.begin() as session:
        session.add(
            Incident(
                id=incident_id,
                project_id=project_id,
                environment_id=uuid7(),
                display_number=1,
                title="Timeline",
                severity="high",
                source="manual",
                detected_at=now,
            )
        )
        await session.flush()
        session.add(
            Investigation(
                id=run_id,
                incident_id=incident_id,
                project_id=project_id,
                attempt=1,
                status="completed",
                snapshot={},
                created_at=now,
            )
        )
        await session.flush()
        # Даже технический event_type не делает присланный AI текст публичным.
        for index, kind in enumerate((*TimelineMilestone, "ai.finding")):
            session.add(
                TimelineEntry(
                    incident_id=incident_id,
                    investigation_id=run_id,
                    event_type=kind,
                    title="restricted title",
                    description="restricted Review/AI text",
                    source={"source_type": "loki", "url": "https://restricted.invalid/log"},
                    service_ids=[str(uuid7())],
                    causality="restricted",
                    occurred_at=now + timedelta(seconds=index),
                )
            )
        session.add(
            Review(
                incident_id=incident_id,
                investigation_id=run_id,
                reviewer_id=uuid7(),
                decision="confirmed",
                comment="restricted Review comment",
            )
        )
    return incident_id, run_id


@pytest.mark.asyncio
@pytest.mark.case(id="INC-ACL-001")
@pytest.mark.parametrize(
    ("permissions", "status", "full"),
    [
        (("project.read",), 200, False),
        (("project.read", "review.write"), 200, False),
        (("project.read", "report.read"), 200, True),
        (("report.read",), 403, False),
        ((), 403, False),
        (None, 404, False),
    ],
)
async def test_timeline_and_review_permission_matrix(
    monkeypatch: pytest.MonkeyPatch,
    sessions: async_sessionmaker[AsyncSession],
    permissions: tuple[str, ...] | None,
    status: int,
    full: bool,
) -> None:
    project_id = uuid7()
    incident_id, run_id = await seed_timeline(sessions, project_id)
    principal = Principal(user_id=uuid7(), session_id=uuid7())
    access = FakeAccessChecker()
    if permissions is not None:
        access.allow(project_id, principal.user_id, *permissions)

    async def authenticate(token: str | None) -> Principal:
        assert token == "test-session"
        return principal

    app = app_with_dependencies(
        monkeypatch,
        {
            BrowserAuth: BrowserAuth(authenticate),
        },
        sessions=sessions,
        request_services={
            IncidentService: lambda uow: incident_service(uow, access, catalog=FakeCatalog()),
            ReportService: lambda uow: ReportService(uow, access),
        },
    )
    paths = app.openapi()["paths"]
    timeline_contract = paths["/api/v1/incidents/{incident_id}/timeline"]["get"]
    assert timeline_contract["x-required-permissions"] == ["project.read"]
    assert timeline_contract["x-optional-permissions"] == ["report.read"]
    assert paths["/api/v1/incidents/{incident_id}/reviews"]["get"]["x-required-permissions"] == [
        "report.read"
    ]
    assert paths["/api/v1/investigations/{investigation_id}/events"]["get"][
        "x-required-permissions"
    ] == ["report.read"]
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
        cookies={"access_token": "test-session"},
    ) as client:
        response = await client.get(f"/api/v1/incidents/{incident_id}/timeline")
        assert response.status_code == status, response.text
        if status == 200:
            items = response.json()["items"]
            if full:
                assert len(items) == 8
                assert all(item["title"] == "restricted title" for item in items)
                assert "restricted Review/AI text" in response.text
            else:
                assert len(items) == len(TimelineMilestone)
                assert "restricted" not in response.text
                assert {item["event_type"] for item in items} == set(TimelineMilestone)
                assert all(item["description"] == "" for item in items)
                assert all(item["source"] == {"source_type": "manual"} for item in items)
        else:
            assert "restricted" not in response.text

        report_status = 404 if permissions is None else 200 if "report.read" in permissions else 403
        reviews = await client.get(f"/api/v1/incidents/{incident_id}/reviews")
        assert reviews.status_code == report_status
        assert ("restricted Review comment" in reviews.text) == (report_status == 200)
        events = await client.get(f"/api/v1/investigations/{run_id}/events")
        assert events.status_code == report_status


@pytest.mark.asyncio
@pytest.mark.case(id="INC-ACL-002")
async def test_milestone_pagination_filters_before_limit_and_rechecks_grant(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    project_id = uuid7()
    incident_id, _ = await seed_timeline(sessions, project_id)
    principal = Principal(user_id=uuid7(), session_id=uuid7())
    access = FakeAccessChecker()
    access.allow(project_id, principal.user_id, "project.read", "report.read")
    async with sessions() as uow_session:
        uow = UnitOfWork(uow_session)
        service = incident_service(uow, access, catalog=FakeCatalog())
        first = await service.timeline(principal, incident_id, limit=1)
        assert first.items[0].event_type == "ai.finding"
        assert first.next_cursor is not None
        access.grants[project_id][principal.user_id].remove("report.read")
        cursor: str | None = first.next_cursor
        seen = []
        while True:
            page = await service.timeline(principal, incident_id, limit=1, cursor=cursor)
            assert len(page.items) == 1
            assert page.items[0].description == ""
            assert page.items[0].source == {"source_type": "manual"}
            seen.append(page.items[0].event_type)
            cursor = page.next_cursor
            if cursor is None:
                break
    assert seen == list(reversed(TimelineMilestone))
    assert len(set(seen)) == len(TimelineMilestone)
