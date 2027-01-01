import asyncio
import hashlib
import json
import os
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from urllib.parse import urlparse
from uuid import UUID, uuid7

import pytest
import pytest_asyncio
from aiip_kit.access.checker import FakeAccessChecker
from aiip_kit.access.model import Principal
from aiip_kit.errors import ProjectNotFoundError
from sqlalchemy import event, func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from src.api.incidents.dto import ChangeIncidentStatusDTO, CreateIncidentDTO, CreateReviewDTO
from src.api.incidents.schemas import IncidentStatusChange, IncidentView
from src.api.investigations.service import InvestigationService
from src.api.reports.service import ReportService
from src.core.ai.schemas import InvestigationEventIn
from src.core.db.dto.incident import IncidentDetailsDTO
from src.core.db.models import (
    IdempotencyKey,
    Incident,
    Investigation,
    InvestigationEvent,
    ProjectTombstone,
    TimelineEntry,
    outbox,
)
from src.core.db.uow import UnitOfWork
from src.core.errors import (
    CallbackConflict,
    IdempotencyConflict,
    IncidentConflict,
    IncidentNotFound,
)
from tests.support.catalog import FakeCatalog
from tests.support.projects import callback_service, incident_service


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
@pytest.mark.case(id="INC-IDEM-001")
async def test_manual_creation_key(
    sessions: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    project_id, key = uuid7(), str(uuid7())
    principal, access = access_for(project_id)
    body = CreateIncidentDTO("API", project_id, uuid7(), "high", datetime.now(UTC))
    catalog = FakeCatalog()
    barrier = asyncio.Barrier(2)

    async def create(
        data: CreateIncidentDTO = body,
        *,
        race: bool = False,
        abort: bool = False,
        token: str | None = key,
        actor: Principal = principal,
    ) -> IncidentDetailsDTO:
        async with sessions() as session:
            uow = UnitOfWork(session)
            lock = uow.tombstones.lock_project

            async def synchronize(project: UUID) -> None:
                await asyncio.wait_for(barrier.wait(), timeout=5)
                await lock(project)

            async def fail() -> None:
                await uow.flush()
                raise RuntimeError("before commit")

            if race:
                monkeypatch.setattr(uow.tombstones, "lock_project", synchronize)
            if abort:
                monkeypatch.setattr(uow, "commit", fail)
            return await incident_service(uow, access, catalog=catalog).create(
                actor, data, "test", token
            )

    with pytest.raises(RuntimeError, match="before commit"):
        await create(replace(body, title="rollback"), abort=True)
    first, second = await asyncio.gather(create(race=True), create(race=True))
    assert first == second
    async with sessions.begin() as session:
        row = await session.get(
            IdempotencyKey, (project_id, principal.user_id, "incident.create", key)
        )
        assert row is not None
        row.expires_at = datetime.now(UTC) - timedelta(days=2)
        assert list(await session.scalars(select(Incident.display_number))) == [1]
        assert await session.scalar(select(func.count()).select_from(TimelineEntry)) == 1
        assert await session.scalar(select(func.count()).select_from(outbox)) == 2
    catalog.calls.clear()
    assert await create() == first
    with pytest.raises(IdempotencyConflict):
        await create(replace(body, severity="low"))
    assert not catalog.calls
    access.remove(project_id, principal.user_id)
    with pytest.raises(ProjectNotFoundError):
        await create()
    access.allow(project_id, principal.user_id, "incident.manage")
    assert (await create(token=None)).id != first.id
    other = Principal(uuid7(), uuid7())
    access.allow(project_id, other.user_id, "incident.manage")
    assert (await create(actor=other)).id != first.id
    another_project = uuid7()
    access.allow(another_project, principal.user_id, "incident.manage")
    assert (await create(replace(body, project_id=another_project))).id != first.id
    async with sessions.begin() as session:
        session.add(ProjectTombstone(project_id=project_id, lifecycle_version=2))
    with pytest.raises(ProjectNotFoundError):
        await create()


@pytest.mark.asyncio
@pytest.mark.case(id="INC-AI-013")
async def test_event_id_claimed_by_another_project_after_lookup(
    sessions: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    event_id = uuid7()

    async def submit(winner: bool) -> None:
        incident_id, run_id = await seed(sessions, status="running", investigation=True)
        body = InvestigationEventIn(
            schema_version="1.0",
            event_id=event_id,
            investigation_id=run_id,
            incident_id=incident_id,
            sequence=1,
            type="tool.started",
            occurred_at=datetime.now(UTC),
            data={},
        )
        async with sessions() as session:
            uow = UnitOfWork(session)
            lookup = uow.events.event_by_id

            async def pause(key: UUID) -> InvestigationEvent | None:
                previous = await lookup(key)
                assert previous is None
                await submit(True)
                return previous

            if not winner:
                monkeypatch.setattr(uow.events, "event_by_id", pause)
            assert (await callback_service(uow).event(body.to_dto())).accepted

    with pytest.raises(CallbackConflict, match="event_id"):
        await submit(False)
    async with sessions() as session:
        assert await session.scalar(select(func.count()).select_from(InvestigationEvent)) == 1
        assert await session.scalar(select(func.sum(Investigation.tool_calls_count))) == 1
        assert await session.scalar(select(func.count()).select_from(outbox)) == 1


@pytest.mark.asyncio
@pytest.mark.case(id="INC-MAN-009")
@pytest.mark.parametrize("size", [1, 5, 20])
async def test_card_reads_services_in_the_same_statement(
    sessions: async_sessionmaker[AsyncSession], size: int
) -> None:
    incident_id, _ = await seed(sessions, status="open")
    async with sessions() as session:
        incident = await session.get(Incident, incident_id)
        assert incident is not None
        principal, access = access_for(incident.project_id)
        await session.rollback()
        service = incident_service(UnitOfWork(session), access, catalog=FakeCatalog())
        ids = [uuid7() for _ in range(size)]
        reads: list[str] = []

        def capture(*args: object) -> None:
            statement = str(args[2])
            if statement.startswith("SELECT"):
                reads.append(statement)

        engine = session.get_bind()
        event.listen(engine, "before_cursor_execute", capture)
        try:
            changed = await service.patch(principal, incident_id, {"service_ids": ids}, 1, "test")
            assert sum("incident_services" in sql for sql in reads) <= 3
            reads.clear()
            card = await service.get(principal, incident_id)
            expected_ids = sorted(ids)
            assert sorted(changed.service_ids) == expected_ids
            assert sorted(card.service_ids) == expected_ids
            assert replace(card, service_ids=changed.service_ids) == changed
            assert len(reads) == 2  # Проект для ACL, затем единый снимок карточки.
            assert "incident_services" in reads[-1]
        finally:
            event.remove(engine, "before_cursor_execute", capture)


@pytest.mark.asyncio
@pytest.mark.case(id="INC-DB-009")
@pytest.mark.parametrize("size", [1024, 65536])
async def test_command_projections(sessions: async_sessionmaker[AsyncSession], size: int) -> None:
    incident_id, run_id = await seed(sessions, status="completed", investigation=True)
    async with sessions.begin() as session:
        incident = await session.get(Incident, incident_id)
        run = await session.get(Investigation, run_id)
        assert incident is not None and run is not None
        incident.description = "d" * 4096
        run.snapshot = {"extra": "x" * size}
        run.context_note = "Retry context"
        principal, access = access_for(incident.project_id)
        access.allow(incident.project_id, principal.user_id, "investigation.run")

    reads: list[str] = []

    def capture(*args: object) -> None:
        statement = str(args[2])
        if statement.startswith("SELECT"):
            reads.append(statement)

    async with sessions() as session:
        uow = UnitOfWork(session)
        service = incident_service(uow, access, catalog=FakeCatalog())
        commands = InvestigationService(uow, access)
        engine = session.get_bind()
        event.listen(engine, "before_cursor_execute", capture)
        try:
            await service.timeline(principal, incident_id)
            await service.reviews(principal, incident_id)
            await ReportService(uow, access).alerts(principal, incident_id, 10, None)
            assert len(reads) == 3 + 3 + 2
            body = CreateReviewDTO(investigation_id=run_id, decision="confirmed", comment="OK")
            await service.add_review(principal, incident_id, body)
            assert not any("incidents.description" in sql for sql in reads)
            assert sum("FROM investigations" in sql for sql in reads) == 1
            assert any(
                sql.split()[:3] == ["SELECT", "investigations.status", "FROM"] for sql in reads
            )
            assert not any("investigations.snapshot" in sql for sql in reads)
            reads.clear()
            retry = await commands.retry(principal, run_id, "retry")
            locks = [sql for sql in reads if "FOR UPDATE" in sql]
            assert len(locks) == 2
            assert "FROM incidents" in locks[0] and "FROM investigations" in locks[1]
            assert sum("investigations.context_note" in sql for sql in reads) == 1
            assert not any("investigations.snapshot" in sql for sql in reads)
            reads.clear()
            assert await commands.retry(principal, run_id, "retry") == retry
            assert not any("incidents.description" in sql for sql in reads)
            for _ in range(2):
                ack = await commands.cancel(principal, retry.id)
                assert ack.status == "canceled"
            assert not any(
                column in sql
                for sql in reads
                for column in ("investigations.snapshot", "investigations.context_note")
            )
        finally:
            event.remove(engine, "before_cursor_execute", capture)
        child = await session.get(Investigation, retry.id)
        assert child is not None and child.context_note == "Retry context"


@pytest.mark.asyncio
@pytest.mark.case(id="INC-REV-008")
async def test_review_requires_own_terminal_attempt(
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    incident_id, pending = await seed(sessions, status="pending", investigation=True)
    _, other = await seed(sessions, status="completed", investigation=True)
    async with sessions() as session:
        incident = await session.get(Incident, incident_id)
        assert incident is not None
        principal, access = access_for(incident.project_id)
        service = incident_service(UnitOfWork(session), access, catalog=FakeCatalog())
        body = CreateReviewDTO(investigation_id=pending, decision="confirmed", comment="OK")
        with pytest.raises(IncidentConflict):
            await service.add_review(principal, incident_id, body)
        await session.rollback()
        with pytest.raises(IncidentNotFound):
            await service.add_review(principal, incident_id, replace(body, investigation_id=other))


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
        row = await uow_session.scalar(select(IdempotencyKey))
        assert row is not None
        row.expires_at = datetime.now(UTC) - timedelta(days=2)
        await uow.commit()
        second = await service.add_review(principal, incident_id, body, "review-key-1")
        with pytest.raises(IdempotencyConflict):
            await service.add_review(
                principal, incident_id, replace(body, comment="!"), "review-key-1"
            )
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
