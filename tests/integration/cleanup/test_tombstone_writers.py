import asyncio
import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from unittest.mock import patch
from uuid import UUID, uuid7

import pytest
import pytest_asyncio
from aiip_kit.access.checker import FakeAccessChecker
from aiip_kit.access.model import Principal
from aiip_kit.errors import ProjectNotFoundError
from aiip_kit.messaging.message import MessageV1
from sqlalchemy import Connection, event, func, select, text
from sqlalchemy.engine import AdaptedConnection
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from src.api.incidents.dto import (
    ChangeIncidentStatusDTO,
    CreateIncidentDTO,
    CreateReviewDTO,
    ReviewDTO,
)
from src.api.investigations.service import InvestigationService
from src.api.reports.service import ReportService
from src.core.ai.schemas import AIResultIn, InvestigationEventIn
from src.core.db.dto.dispatch import CancelClaim, DispatchClaim, ResultClaim
from src.core.db.models import (
    Evidence,
    Hypothesis,
    IdempotencyKey,
    Incident,
    Investigation,
    InvestigationEvent,
    InvestigationResult,
    ProjectTombstone,
    RcaReport,
    Review,
    TimelineEntry,
    outbox,
)
from src.core.db.repositories.cleanup import CleanupRepository
from src.core.db.repositories.dispatch import DispatchRepository
from src.core.db.repositories.incident import IncidentRepository
from src.core.db.uow import UnitOfWork
from src.core.errors import IncidentNotFound, InvestigationNotFound, ReportNotFound
from tests.support.ai import result_payload
from tests.support.catalog import FakeCatalog
from tests.support.projects import callback_service, handle_cleanup, incident_service


@pytest_asyncio.fixture
async def sessions() -> AsyncIterator[async_sessionmaker[AsyncSession]]:
    engine = create_async_engine(os.environ["AIIP_TEST_DATABASE_URL"])
    try:
        yield async_sessionmaker(engine, expire_on_commit=False)
    finally:
        await engine.dispose()


async def seed(
    sessions: async_sessionmaker[AsyncSession], action: str
) -> tuple[UUID, UUID, UUID, UUID]:
    project_id, incident_id, run_id, lease = (uuid7() for _ in range(4))
    now = datetime.now(UTC)
    async with sessions.begin() as session:
        session.add(
            Incident(
                id=incident_id,
                project_id=project_id,
                environment_id=uuid7(),
                display_number=1,
                title="Before cleanup",
                severity="high",
                source="manual",
                status="investigating",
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
                status="failed" if action in {"review", "retry"} else "pending",
                admission_state="admitted"
                if action in {"claim_result", "apply_result", "claim_cancel", "apply_cancel"}
                else "not_sent",
                snapshot={"start_request": {"investigation_id": str(run_id)}},
                created_at=now,
                deadline=now
                + timedelta(seconds=-1 if action in {"claim_timeout", "apply_result"} else 1200),
                cancel_requested_at=now if action in {"claim_cancel", "apply_cancel"} else None,
                lease_token=lease,
            )
        )
    return project_id, incident_id, run_id, lease


def access_for(project_id: UUID) -> tuple[Principal, FakeAccessChecker]:
    principal = Principal(user_id=uuid7(), session_id=uuid7())
    access = FakeAccessChecker()
    access.allow(
        project_id,
        principal.user_id,
        "project.read",
        "incident.manage",
        "investigation.run",
        "review.write",
        "report.read",
    )
    return principal, access


@pytest.mark.asyncio
@pytest.mark.case(id="INC-DEL-005")
@pytest.mark.parametrize(
    "view",
    ["page", "detail", "history", "report", "timeline", "reviews", "alerts", "cancel", "retry"],
)
async def test_read_during_cleanup(sessions: async_sessionmaker[AsyncSession], view: str) -> None:
    project, incident, run, _ = await seed(sessions, "result")
    principal, access = access_for(project)
    async with sessions() as session:
        body = AIResultIn.model_validate(result_payload(incident, run))
        await callback_service(UnitOfWork(session)).result(body.to_dto())

    async def cleanup(_: object) -> None:
        message = MessageV1.event(
            "project.deleting", "projects", {}, project_id=project, lifecycle_version=1
        )
        await handle_cleanup(sessions, message, 1)

    reads = 0

    def after_read(connection: Connection, *args: object) -> None:
        nonlocal reads
        reads += 1
        # Удаление на другом соединении после SELECT, до следующего чтения.
        if reads == (2 if view == "detail" else 1):
            driver = connection.connection.dbapi_connection
            assert isinstance(driver, AdaptedConnection)
            driver.run_async(cleanup)

    async with sessions() as session:
        uow = UnitOfWork(session)
        incidents = incident_service(uow, access, catalog=FakeCatalog())
        investigations = InvestigationService(uow, access)
        reports = ReportService(uow, access)
        engine = session.get_bind()
        event.listen(engine, "after_cursor_execute", after_read)
        try:
            if view == "page":
                page = await investigations.list_for_project(principal, project)
                assert [item.id for item in page.items] == [run]
            elif view == "detail":
                assert (await investigations.get(principal, run)).id == run
            elif view == "history":
                with pytest.raises(IncidentNotFound):
                    await investigations.list_for_incident(principal, incident)
            elif view == "timeline":
                with pytest.raises(IncidentNotFound):
                    await incidents.timeline(principal, incident)
            elif view == "reviews":
                with pytest.raises(IncidentNotFound):
                    await incidents.reviews(principal, incident)
            elif view == "alerts":
                assert not (await reports.alerts(principal, incident, 10, None)).items
            elif view == "cancel":
                with pytest.raises(InvestigationNotFound):
                    await investigations.cancel(principal, run)
            elif view == "retry":
                with pytest.raises(InvestigationNotFound):
                    await investigations.retry(principal, run, "deleted")
            else:
                assert (await reports.internal_report(run)).incident.id == str(incident)
        finally:
            event.remove(engine, "after_cursor_execute", after_read)
        assert not (await investigations.list_for_project(principal, project)).items
        with pytest.raises(InvestigationNotFound):
            await investigations.get(principal, run)
        with pytest.raises(ReportNotFound):
            await reports.internal_report(run)


@pytest.mark.asyncio
@pytest.mark.case(id="INC-DEL-002")
@pytest.mark.parametrize(
    "action",
    [
        "create",
        "patch",
        "status",
        "review",
        "start",
        "cancel",
        "retry",
        "event",
        "result",
        "claim_start",
        "claim_result",
        "claim_cancel",
        "claim_timeout",
        "apply_start",
        "apply_cancel",
        "apply_result",
    ],
)
async def test_tombstone_blocks_all_writers_and_dispatch(
    sessions: async_sessionmaker[AsyncSession], action: str
) -> None:
    project_id, incident_id, run_id, lease = await seed(sessions, action)
    principal, access = access_for(project_id)
    # ACL намеренно остаётся разрешающим: локальная tombstone сильнее кеша прав.
    async with sessions.begin() as session:
        await CleanupRepository(session).mark_deleting(project_id, 1)

    async def write() -> None:
        async with sessions() as uow_session:
            uow = UnitOfWork(uow_session)
            incidents = incident_service(uow, access, catalog=FakeCatalog())
            investigations = InvestigationService(uow, access)
            callbacks = callback_service(uow)
            match action:
                case "create":
                    await incidents.create(
                        principal,
                        CreateIncidentDTO(
                            project_id=project_id,
                            environment_id=uuid7(),
                            title="Late",
                            service_ids=[],
                            severity="high",
                            detected_at=datetime.now(UTC),
                        ),
                        "Bearer test",
                    )
                case "patch":
                    await incidents.patch(
                        principal, incident_id, {"title": "Late"}, 1, "Bearer test"
                    )
                case "status":
                    await incidents.change_status(
                        principal, incident_id, ChangeIncidentStatusDTO(status="resolved")
                    )
                case "review":
                    await incidents.add_review(
                        principal,
                        incident_id,
                        CreateReviewDTO(
                            investigation_id=run_id, decision="confirmed", comment="Late"
                        ),
                    )
                case "start":
                    await investigations.start(principal, incident_id, None, "late")
                case "cancel":
                    await investigations.cancel(principal, run_id)
                case "retry":
                    await investigations.retry(principal, run_id, "late")
                case "event":
                    await callbacks.event(
                        InvestigationEventIn(
                            schema_version="1.0",
                            event_id=uuid7(),
                            investigation_id=run_id,
                            incident_id=incident_id,
                            sequence=1,
                            type="investigation.started",
                            occurred_at=datetime.now(UTC),
                            data={"current_step": 1},
                        ).to_dto()
                    )
                case "result":
                    await callbacks.result(
                        AIResultIn.model_validate(
                            result_payload(incident_id, run_id, summary="Late")
                        ).to_dto()
                    )
                case _:
                    raise AssertionError(action)

    if action.startswith(("claim_", "apply_")):
        async with sessions.begin() as session:
            dispatch = DispatchRepository(session)
            match action:
                case "apply_start":
                    assert not await dispatch.apply_start(
                        DispatchClaim(run_id, lease, "unknown", {}),
                        state="admitted",
                        status="running",
                    )
                case "apply_cancel":
                    assert (
                        await dispatch.apply_cancel(
                            CancelClaim(run_id, lease, "admitted"), delivered=True
                        )
                        is None
                    )
                case "apply_result":
                    assert (
                        await dispatch.finish_result_check(ResultClaim(run_id, incident_id, lease))
                        is None
                    )
                case _:
                    assert await getattr(dispatch, action)() is None
    else:
        with pytest.raises(ProjectNotFoundError):
            await write()
    async with sessions() as session:
        incident = await session.get(Incident, incident_id)
        run = await session.get(Investigation, run_id)
        assert incident is not None and incident.title == "Before cleanup" and incident.version == 1
        assert run is not None and run.lease_token == lease
        assert run.status == ("failed" if action in {"review", "retry"} else "pending")
        for model in (
            Review,
            InvestigationEvent,
            InvestigationResult,
            TimelineEntry,
            RcaReport,
            IdempotencyKey,
            Evidence,
            Hypothesis,
        ):
            assert await session.scalar(select(func.count()).select_from(model)) == 0
        assert await session.scalar(select(func.count()).select_from(outbox)) == 0
    await handle_cleanup(
        sessions,
        MessageV1.event(
            "project.deleting", "projects", {}, project_id=project_id, lifecycle_version=1
        ),
        1,
    )
    async with sessions() as session:
        assert await session.get(Incident, incident_id) is None
        assert await session.get(Investigation, run_id) is None
        assert await session.get(ProjectTombstone, project_id) is not None
        assert await session.scalar(select(func.count()).select_from(outbox)) == 1


@pytest.mark.asyncio
@pytest.mark.case(id="INC-DEL-003")
async def test_writer_holds_project_gate_until_commit_before_cleanup(
    sessions: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    project_id, incident_id, run_id, _ = await seed(sessions, "review")
    principal, access = access_for(project_id)
    locked, resume = asyncio.Event(), asyncio.Event()
    original = IncidentRepository.lock_for_review
    writer = None
    cleanup = None

    async def pause(repo: IncidentRepository, target: UUID) -> Incident | None:
        row = await original(repo, target)
        if asyncio.current_task() is writer:
            locked.set()
            await resume.wait()
        return row

    monkeypatch.setattr(IncidentRepository, "lock_for_review", pause)
    try:

        async def add_review() -> ReviewDTO:
            async with sessions() as session:
                return await incident_service(
                    UnitOfWork(session), access, catalog=FakeCatalog()
                ).add_review(
                    principal,
                    incident_id,
                    CreateReviewDTO(
                        investigation_id=run_id, decision="confirmed", comment="Before delete"
                    ),
                )

        writer = asyncio.create_task(add_review())
        await asyncio.wait_for(locked.wait(), timeout=10)
        cleanup = asyncio.create_task(
            handle_cleanup(
                sessions,
                MessageV1.event(
                    "project.deleting", "projects", {}, project_id=project_id, lifecycle_version=1
                ),
                1,
            )
        )

        async def wait_for_cleanup_gate() -> None:
            async with sessions() as session:
                while True:
                    await session.execute(text("SELECT pg_stat_clear_snapshot()"))
                    if await session.scalar(
                        text(
                            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity "
                            "WHERE datname = current_database() AND wait_event_type = 'Lock' "
                            "AND query LIKE 'SELECT pg_advisory_xact_lock%')"
                        )
                    ):
                        assert await session.get(ProjectTombstone, project_id) is None
                        return
                    if cleanup is not None and cleanup.done():
                        await cleanup
                        raise AssertionError("Cleanup did not wait for writer")
                    await asyncio.sleep(0.01)

        await asyncio.wait_for(wait_for_cleanup_gate(), timeout=10)
        resume.set()
        await asyncio.wait_for(writer, timeout=10)
        await asyncio.wait_for(cleanup, timeout=10)
        async with sessions() as session:
            assert await session.scalar(select(func.count()).select_from(Review)) == 0
            assert await session.get(Incident, incident_id) is None
            assert await session.scalar(select(func.count()).select_from(outbox)) == 1
    finally:
        resume.set()
        for task in (writer, cleanup):
            if task is not None and not task.done():
                task.cancel()
        await asyncio.gather(
            *(task for task in (writer, cleanup) if task is not None), return_exceptions=True
        )


@pytest.mark.asyncio
@pytest.mark.case(id="INC-DEL-004")
@pytest.mark.parametrize("action", ["claim_start", "claim_result", "claim_cancel", "claim_timeout"])
async def test_tombstoned_candidate_does_not_starve_active_project(
    sessions: async_sessionmaker[AsyncSession], action: str
) -> None:
    deleted_project, _, deleted_run, deleted_lease = await seed(sessions, action)
    async with sessions.begin() as session:
        await CleanupRepository(session).mark_deleting(deleted_project, 1)
    _, _, active_run, _ = await seed(sessions, action)
    async with sessions.begin() as session:
        claim = await getattr(DispatchRepository(session), action)()
        assert claim is not None
        claimed_id = claim[0].id if action == "claim_timeout" else claim.investigation_id
        assert claimed_id == active_run
    async with sessions() as session:
        deleted = await session.get(Investigation, deleted_run)
        assert deleted is not None
        assert deleted.status == "pending"
        assert deleted.lease_token == deleted_lease


@pytest.mark.asyncio
@pytest.mark.case(id="INC-AI-014")
@pytest.mark.parametrize("action", ["claim_start", "claim_result", "claim_cancel"])
async def test_dispatch_lease_uses_database_clock(
    sessions: async_sessionmaker[AsyncSession], action: str
) -> None:
    _, _, run_id, _ = await seed(sessions, action)
    async with sessions.begin() as session:
        before = await session.scalar(select(func.clock_timestamp()))
        assert isinstance(before, datetime)
        with patch("src.core.db.repositories.dispatch.datetime") as slow:
            slow.now.return_value = before - timedelta(seconds=20)
            claim = await getattr(DispatchRepository(session), action)()
            assert claim is not None
    async with sessions.begin() as session:
        after = await session.scalar(select(func.clock_timestamp()))
        assert isinstance(after, datetime)
        with patch("src.core.db.repositories.dispatch.datetime") as fast:
            fast.now.return_value = after + timedelta(seconds=20)
            repository = DispatchRepository(session)
            assert await getattr(repository, action)() is None
            delay = await repository.next_delay()
            assert delay is not None and 0 < delay <= 30
        run = await session.get(Investigation, run_id)
        assert run is not None and run.lease_token == claim.lease_token
        assert run.lease_until is not None
        assert before <= run.lease_until - timedelta(seconds=30) <= after
