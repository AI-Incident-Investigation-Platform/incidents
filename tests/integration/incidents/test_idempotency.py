import hashlib
import json
import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from urllib.parse import urlparse
from uuid import UUID, uuid7

import pytest
import pytest_asyncio
from aiip_kit.access.checker import FakeAccessChecker
from aiip_kit.access.model import Principal
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from src.api.incidents.dto import ChangeIncidentStatusDTO, CreateReviewDTO
from src.api.incidents.schemas import IncidentStatusChange, IncidentView
from src.core.db.models import IdempotencyKey, Incident, Investigation, TimelineEntry, outbox
from src.core.db.uow import UnitOfWork
from src.core.errors import IdempotencyConflict
from tests.support.catalog import FakeCatalog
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


async def seed(
    sessions: async_sessionmaker[AsyncSession],
    *,
    status: str,
    investigation: bool = False,
    admission: str = "admitted",
) -> tuple[UUID, UUID]:
    project_id, incident_id, run_id = (uuid7() for _ in range(3))
    now = datetime.now(UTC)
    async with sessions.begin() as session:
        session.add(
            Incident(
                id=incident_id,
                project_id=project_id,
                environment_id=uuid7(),
                display_number=1,
                title="Seed",
                severity="high",
                source="manual",
                status="investigating" if investigation else "open",
                detected_at=now,
            )
        )
        if investigation:
            session.add(
                Investigation(
                    id=run_id,
                    incident_id=incident_id,
                    project_id=project_id,
                    attempt=1,
                    status=status,
                    admission_state=admission,
                    snapshot={"start_request": {"investigation_id": str(run_id)}},
                    created_at=now,
                    deadline=now + timedelta(seconds=1200),
                )
            )
    return incident_id, run_id


def access_for(project_id: UUID) -> tuple[Principal, FakeAccessChecker]:
    principal = Principal(user_id=uuid7(), session_id=uuid7())
    access = FakeAccessChecker()
    access.allow(
        project_id,
        principal.user_id,
        "project.read",
        "incident.manage",
        "review.write",
        "report.read",
    )
    return principal, access


@pytest.mark.asyncio
@pytest.mark.case(id="INC-REV-007")
async def test_review_project(sessions: async_sessionmaker[AsyncSession]) -> None:
    incident_id, run_id = await seed(sessions, status="completed", investigation=True)
    async with sessions() as session:
        incident = await session.get(Incident, incident_id)
        assert incident is not None
        project_id = incident.project_id
        principal, access = access_for(project_id)
        uow = UnitOfWork(session)
        service = incident_service(uow, access, catalog=FakeCatalog())
        body = CreateReviewDTO(investigation_id=run_id, decision="confirmed", comment="Ок")
        review = await service.add_review(principal, incident_id, body)
        assert await uow.reviews.exists_in_project(project_id, review.id)
        assert not await uow.reviews.exists_in_project(uuid7(), review.id)
        assert not await uow.reviews.exists_in_project(project_id, uuid7())


@pytest.mark.asyncio
@pytest.mark.case(id="INC-REV-003")
async def test_repeated_review_with_same_key_returns_same_object(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    incident_id, run_id = await seed(sessions, status="completed", investigation=True)
    async with sessions() as session:
        incident = await session.get(Incident, incident_id)
        assert incident is not None
        project_id = incident.project_id
    principal, access = access_for(project_id)
    async with sessions() as uow_session:
        uow = UnitOfWork(uow_session)
        service = incident_service(uow, access, catalog=FakeCatalog())
        body = CreateReviewDTO(investigation_id=run_id, decision="confirmed", comment="Ок")
        first = await service.add_review(principal, incident_id, body, "review-key-1")
        second = await service.add_review(principal, incident_id, body, "review-key-1")
    assert second.id == first.id
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(IdempotencyKey)) == 1
        entries = (
            await session.scalars(
                select(TimelineEntry).where(TimelineEntry.event_type == "review.created")
            )
        ).all()
        assert len(entries) == 1
        messages = (await session.execute(select(outbox))).all()
        assert (
            sum(
                row.destination["exchange"] == "incidents.events"
                and row.destination["routing_key"] == "review.created"
                for row in messages
            )
            == 1
        )


@pytest.mark.asyncio
@pytest.mark.case(id="INC-REV-004")
async def test_same_key_with_other_body_conflicts(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    incident_id, run_id = await seed(sessions, status="completed", investigation=True)
    async with sessions() as session:
        incident = await session.get(Incident, incident_id)
        assert incident is not None
        project_id = incident.project_id
    principal, access = access_for(project_id)
    async with sessions() as uow_session:
        uow = UnitOfWork(uow_session)
        service = incident_service(uow, access, catalog=FakeCatalog())
        await service.add_review(
            principal,
            incident_id,
            CreateReviewDTO(investigation_id=run_id, decision="confirmed", comment="Ок"),
            "review-key-1",
        )
        with pytest.raises(IdempotencyConflict):
            await service.add_review(
                principal,
                incident_id,
                CreateReviewDTO(investigation_id=run_id, decision="rejected", comment="Другое"),
                "review-key-1",
            )


@pytest.mark.asyncio
@pytest.mark.case(id="INC-REV-005")
async def test_review_without_key_appends_distinct_reviews(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    incident_id, run_id = await seed(sessions, status="completed", investigation=True)
    async with sessions() as session:
        incident = await session.get(Incident, incident_id)
        assert incident is not None
        project_id = incident.project_id
    principal, access = access_for(project_id)
    async with sessions() as uow_session:
        uow = UnitOfWork(uow_session)
        service = incident_service(uow, access, catalog=FakeCatalog())
        body = CreateReviewDTO(investigation_id=run_id, decision="confirmed", comment="Ок")
        first = await service.add_review(principal, incident_id, body)
        second = await service.add_review(principal, incident_id, body)
    assert first.id != second.id


@pytest.mark.asyncio
@pytest.mark.case(id="INC-RES-001")
async def test_repeated_resolve_with_same_key_returns_stored_view(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    incident_id, _ = await seed(sessions, status="open")
    async with sessions() as session:
        incident = await session.get(Incident, incident_id)
        assert incident is not None
        project_id = incident.project_id
    principal, access = access_for(project_id)
    async with sessions() as uow_session:
        uow = UnitOfWork(uow_session)
        service = incident_service(uow, access, catalog=FakeCatalog())
        body = ChangeIncidentStatusDTO(status="resolved", comment="Проверено")
        first = await service.change_status(principal, incident_id, body, "resolve-key-1")
        second = await service.change_status(principal, incident_id, body, "resolve-key-1")
        assert second.status == "resolved" and second.version == first.version
        with pytest.raises(IdempotencyConflict):
            await service.change_status(
                principal,
                incident_id,
                ChangeIncidentStatusDTO(status="open", comment="Другое"),
                "resolve-key-1",
            )
    async with sessions() as session:
        entries = (
            await session.scalars(
                select(TimelineEntry).where(TimelineEntry.event_type == "incident.resolved")
            )
        ).all()
        assert len(entries) == 1


@pytest.mark.asyncio
@pytest.mark.case(id="INC-RES-002")
async def test_resolve_replays_a_preexisting_http_snapshot(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    incident_id, _ = await seed(sessions, status="open")
    now = datetime.now(UTC)
    body = IncidentStatusChange(status="resolved")
    async with sessions.begin() as session:
        incident = await session.get(Incident, incident_id)
        assert incident is not None
        principal, access = access_for(incident.project_id)
        snapshot = IncidentView(
            id=incident.id,
            title=incident.title,
            description=None,
            project_id=incident.project_id,
            environment_id=incident.environment_id,
            service_ids=[],
            severity="high",
            status="resolved",
            source="manual",
            detected_at=incident.detected_at,
            created_at=incident.created_at,
            updated_at=now,
            resolved_at=now,
            version=2,
        ).model_dump(mode="json")
        canonical = json.dumps(
            [str(incident_id), body.model_dump(mode="json")],
            sort_keys=True,
            separators=(",", ":"),
        )
        session.add(
            IdempotencyKey(
                project_id=incident.project_id,
                actor_id=principal.user_id,
                operation="incident.status",
                key="legacy-resolve",
                request_hash=hashlib.sha256(canonical.encode()).hexdigest(),
                response={"incident": snapshot},
                expires_at=now + timedelta(days=1),
            )
        )

    async with sessions() as uow_session:
        uow = UnitOfWork(uow_session)
        service = incident_service(uow, access, catalog=FakeCatalog())
        dto = await service.change_status(
            principal, incident_id, ChangeIncidentStatusDTO(status="resolved"), "legacy-resolve"
        )
    assert IncidentView.model_validate(dto).model_dump(mode="json") == snapshot
    async with sessions() as session:
        incident = await session.get(Incident, incident_id)
        assert incident is not None and incident.status == "open"
        assert await session.scalar(select(func.count()).select_from(outbox)) == 0


@pytest.mark.asyncio
@pytest.mark.case(id="INC-INV-010")
async def test_local_cancel_of_pending_run_leaves_consistent_history(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    from src.api.investigations.service import InvestigationService

    incident_id, run_id = await seed(
        sessions, status="pending", investigation=True, admission="not_sent"
    )
    async with sessions() as session:
        incident = await session.get(Incident, incident_id)
        assert incident is not None
        project_id = incident.project_id
    principal = Principal(user_id=uuid7(), session_id=uuid7())
    access = FakeAccessChecker()
    access.allow(project_id, principal.user_id, "project.read", "investigation.run")
    before = datetime.now(UTC)
    async with sessions() as uow_session:
        uow = UnitOfWork(uow_session)
        ack = await InvestigationService(uow, access).cancel(principal, run_id)
    assert ack.status == "canceled"
    async with sessions() as session:
        incident = await session.get(Incident, incident_id)
        assert incident is not None and incident.status == "open"
        assert incident.updated_at is not None and incident.updated_at >= before
        entries = (
            await session.scalars(
                select(TimelineEntry).where(TimelineEntry.investigation_id == run_id)
            )
        ).all()
        assert [entry.event_type for entry in entries] == ["investigation.finished"]
        events = await UnitOfWork(session).events.events(run_id, 0, 10)
        assert [(row.sequence, row.kind) for row in events] == [(1, "investigation.canceled")]
        messages = {body["type"]: body for body in await session.scalars(select(outbox.c.body))}
        assert messages["investigation.event"]["data"] == events[0].payload
        assert (
            messages["incident.updated"]["causation_id"]
            == messages["investigation.finished"]["message_id"]
        )
