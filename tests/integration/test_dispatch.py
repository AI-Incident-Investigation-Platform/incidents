import os
from datetime import UTC, datetime, timedelta
from urllib.parse import urlparse
from uuid import uuid7

import pytest
from aiip_kit.access.checker import FakeAccessChecker
from aiip_kit.access.model import Principal
from sqlalchemy import event, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from src.api.incidents.dto import CreateIncidentDTO
from src.api.investigations.service import InvestigationService
from src.core.ai.client import FakeAiClient
from src.core.ai.schemas import AIResultIn, InvestigationEventIn
from src.core.db.models import Incident, InvestigationResult, outbox
from src.core.db.repositories.investigation import InvestigationRepository
from src.core.db.uow import UnitOfWork
from src.worker.dispatch import DispatchWorker
from tests.support.ai import report
from tests.support.catalog import FakeCatalog
from tests.support.projects import callback_service, incident_service


@pytest.mark.asyncio
@pytest.mark.case(id="INC-AI-002")
async def test_lost_start_response_uses_readback_before_retry() -> None:
    url = os.environ.get("AIIP_TEST_DATABASE_URL")
    if not url:
        pytest.skip("AIIP_TEST_DATABASE_URL is required")
    if not urlparse(url).path.lstrip("/").startswith("incidents_test"):
        raise RuntimeError("Integration test requires an incidents_test database")
    engine = create_async_engine(url)
    project_id, environment_id, user_id, session_id = (uuid7() for _ in range(4))
    principal = Principal(user_id=user_id, session_id=session_id)
    access = FakeAccessChecker()
    access.allow(project_id, user_id, "incident.manage", "investigation.run")
    try:
        async with engine.connect() as connection:
            transaction = await connection.begin()
            try:
                sessions = async_sessionmaker(
                    bind=connection, join_transaction_mode="create_savepoint"
                )
                async with sessions() as uow_session:
                    uow = UnitOfWork(uow_session)
                    incident = await incident_service(uow, access, catalog=FakeCatalog()).create(
                        principal,
                        CreateIncidentDTO(
                            title="CPU high",
                            project_id=project_id,
                            environment_id=environment_id,
                            service_ids=[],
                            severity="high",
                            detected_at=datetime.now(UTC),
                        ),
                        "Bearer test",
                    )
                async with sessions() as uow_session:
                    uow = UnitOfWork(uow_session)
                    run = await InvestigationService(uow, access).start(
                        principal, incident.id, None, "lost-response"
                    )
                ai = FakeAiClient()
                ai.lose_start_response = True
                async with sessions() as uow_session:
                    uow = UnitOfWork(uow_session)
                    worker = DispatchWorker(uow, ai, callback_service(uow))
                    assert await uow.dispatch.next_delay() == 0
                    reads: list[str] = []

                    def capture(*args: object) -> None:
                        if str(args[2]).startswith("SELECT"):
                            reads.append(str(args[2]))

                    event.listen(connection.sync_connection, "before_cursor_execute", capture)
                    assert await worker.run_once()
                    start_reads = reads.copy()
                    retry = await uow.dispatch.next_delay()
                    assert retry is not None and 0 < retry <= 5
                    async with sessions.begin() as session:
                        row = await InvestigationRepository(session).get(run.id)
                        assert row is not None and row.admission_state == "unknown"
                        row.next_start_at = datetime.now(UTC) - timedelta(seconds=1)
                    assert await worker.run_once()
                    async with sessions() as session:
                        row = await InvestigationRepository(session).get(run.id)
                        assert row is not None and row.admission_state == "admitted"
                    assert len(ai.starts) == 1

                    ai.results[run.id] = {
                        "schema_version": "1.0",
                        "event_id": str(uuid7()),
                        "investigation_id": str(run.id),
                        "incident_id": str(incident.id),
                        "status": "inconclusive",
                        "finished_at": datetime.now(UTC).isoformat(),
                        "report": report(
                            incident.id,
                            run.id,
                            outcome="inconclusive",
                            summary="Недостаточно данных",
                            root_cause=None,
                        ).model_dump(mode="json"),
                        "hypotheses": [],
                        "evidence": [],
                        "timeline": [],
                    }
                    reads.clear()
                    assert await worker.run_once()
                    result_reads = reads.copy()
                    async with sessions() as session:
                        version = await session.scalar(
                            select(Incident.version).where(Incident.id == incident.id)
                        )
                        assert version is not None
                    reads.clear()
                    duplicate = AIResultIn.model_validate(ai.results[run.id]).to_dto()
                    assert (await callback_service(uow).result(duplicate)).deduplicated
                    event.remove(connection.sync_connection, "before_cursor_execute", capture)
                    assert sum("investigations.snapshot" in q for q in start_reads) == 1
                    assert sum("investigations.snapshot" in q for q in result_reads) <= 2
                    assert not any("investigation_results.payload" in q for q in reads)
                    assert not await worker.run_once()
                    assert await uow.dispatch.next_delay() is None
                async with sessions() as session:
                    result = await session.get(InvestigationResult, run.id)
                    current = await session.get(Incident, incident.id)
                    assert result is not None and result.status == "inconclusive"
                    assert current is not None and current.status == "awaiting_review"
                    assert current.version == version
                    finished = await session.scalars(
                        select(outbox.c.body["data"]["investigation_id"].astext).where(
                            outbox.c.body["type"].astext == "investigation.finished",
                            outbox.c.body["data"]["investigation_id"].astext == str(run.id),
                        )
                    )
                    assert finished.all() == [str(run.id)]
            finally:
                await transaction.rollback()
    finally:
        await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.case(id="INC-AI-003")
async def test_cancel_after_lost_start_response_reaches_ai() -> None:
    url = os.environ.get("AIIP_TEST_DATABASE_URL")
    if not url:
        pytest.skip("AIIP_TEST_DATABASE_URL is required")
    if not urlparse(url).path.lstrip("/").startswith("incidents_test"):
        raise RuntimeError("Integration test requires an incidents_test database")
    engine = create_async_engine(url)
    project_id, environment_id, user_id, session_id = (uuid7() for _ in range(4))
    principal = Principal(user_id=user_id, session_id=session_id)
    access = FakeAccessChecker()
    access.allow(project_id, user_id, "incident.manage", "investigation.run")
    try:
        async with engine.connect() as connection:
            transaction = await connection.begin()
            try:
                sessions = async_sessionmaker(
                    bind=connection, join_transaction_mode="create_savepoint"
                )
                async with sessions() as uow_session:
                    uow = UnitOfWork(uow_session)
                    incident = await incident_service(uow, access, catalog=FakeCatalog()).create(
                        principal,
                        CreateIncidentDTO(
                            title="Cancel uncertain start",
                            project_id=project_id,
                            environment_id=environment_id,
                            service_ids=[],
                            severity="high",
                            detected_at=datetime.now(UTC),
                        ),
                        "Bearer test",
                    )
                async with sessions() as uow_session:
                    uow = UnitOfWork(uow_session)
                    service = InvestigationService(uow, access)
                    run = await service.start(principal, incident.id, None, "cancel-unknown")
                    ai = FakeAiClient()
                    ai.lose_start_response = True
                    worker = DispatchWorker(uow, ai, callback_service(uow))
                    assert await worker.run_once()
                    await service.cancel(principal, run.id)
                    assert await worker.run_once()
                    assert ai.cancels == [run.id]
                    async with sessions() as session:
                        row = await InvestigationRepository(session).get(run.id)
                        assert row is not None and row.cancel_delivered_at is not None
                    second_incident = await incident_service(
                        uow, access, catalog=FakeCatalog()
                    ).create(
                        principal,
                        CreateIncidentDTO(
                            title="Start never admitted",
                            project_id=project_id,
                            environment_id=environment_id,
                            service_ids=[],
                            severity="high",
                            detected_at=datetime.now(UTC),
                        ),
                        "Bearer test",
                    )
                    second = await service.start(
                        principal, second_incident.id, None, "cancel-not-found"
                    )
                    async with sessions.begin() as session:
                        row = await InvestigationRepository(session).get(second.id)
                        assert row is not None
                        row.admission_state = "unknown"
                        row.deadline = datetime.now(UTC) - timedelta(seconds=1)
                    await service.cancel(principal, second.id)
                    assert await worker.run_once()
                async with sessions() as session:
                    row = await InvestigationRepository(session).get(second.id)
                    assert row is not None and row.status == "timed_out"
                    messages = (await session.execute(select(outbox.c.body))).scalars().all()
                    assert any(
                        body["type"] == "investigation.finished"
                        and body["data"]["investigation_id"] == str(second.id)
                        for body in messages
                    )
            finally:
                await transaction.rollback()
    finally:
        await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.case(id="INC-AI-004")
@pytest.mark.parametrize(
    "early_terminal", [None, "investigation.timed_out", "investigation.completed"]
)
async def test_deadline_closes_attempt_and_releases_incident(early_terminal: str | None) -> None:
    url = os.environ.get("AIIP_TEST_DATABASE_URL")
    if not url:
        pytest.skip("AIIP_TEST_DATABASE_URL is required")
    if not urlparse(url).path.lstrip("/").startswith("incidents_test"):
        raise RuntimeError("Integration test requires an incidents_test database")
    engine = create_async_engine(url)
    project_id, environment_id, user_id, session_id = (uuid7() for _ in range(4))
    principal = Principal(user_id=user_id, session_id=session_id)
    access = FakeAccessChecker()
    access.allow(project_id, user_id, "incident.manage", "investigation.run")
    try:
        async with engine.connect() as connection:
            transaction = await connection.begin()
            try:
                sessions = async_sessionmaker(
                    bind=connection, join_transaction_mode="create_savepoint"
                )
                async with sessions() as uow_session:
                    uow = UnitOfWork(uow_session)
                    incident = await incident_service(uow, access, catalog=FakeCatalog()).create(
                        principal,
                        CreateIncidentDTO(
                            title="AI deadline",
                            project_id=project_id,
                            environment_id=environment_id,
                            service_ids=[],
                            severity="high",
                            detected_at=datetime.now(UTC),
                        ),
                        "Bearer test",
                    )
                async with sessions() as uow_session:
                    uow = UnitOfWork(uow_session)
                    service = InvestigationService(uow, access)
                    run = await service.start(principal, incident.id, None, "timeout")
                    callbacks = callback_service(uow)
                    progress = InvestigationEventIn(
                        schema_version="1.0",
                        event_id=uuid7(),
                        investigation_id=run.id,
                        incident_id=incident.id,
                        sequence=1,
                        type="investigation.progress",
                        occurred_at=datetime.now(UTC),
                        data={},
                    )
                    await callbacks.event(progress.to_dto())
                    if early_terminal:
                        early = progress.model_copy(
                            update={"event_id": uuid7(), "sequence": 2, "type": early_terminal}
                        )
                        await callbacks.event(early.to_dto())
                    async with sessions.begin() as session:
                        row = await InvestigationRepository(session).get(run.id)
                        assert row is not None
                        row.deadline = datetime.now(UTC) - timedelta(seconds=1)
                    ai = FakeAiClient()
                    worker = DispatchWorker(uow, ai, callback_service(uow))
                    assert await worker.run_once()
                    assert not await worker.run_once()
                    assert ai.starts == []
                    sequence = 3 if early_terminal == "investigation.completed" else 2
                    late = progress.model_copy(update={"event_id": uuid7(), "sequence": sequence})
                    ack = await callbacks.event(late.to_dto())
                    assert not ack.accepted and ack.deduplicated
                    async with sessions() as session:
                        row = await InvestigationRepository(session).get(run.id)
                        result = await session.get(InvestigationResult, run.id)
                        current = await session.get(Incident, incident.id)
                        assert row is not None and row.status == "timed_out"
                        assert result is not None and result.status == "timed_out"
                        events = await UnitOfWork(session).events.events(run.id, 1, 10)
                        assert [(e.payload["sequence"], e.kind) for e in events] == [
                            (2, "investigation.timed_out")
                        ]
                        assert not await UnitOfWork(session).events.events(run.id, 2, 10)
                        if early_terminal:
                            assert await UnitOfWork(session).events.event_by_id(early.event_id)
                        live = (
                            await session.scalars(
                                select(outbox.c.body).where(
                                    outbox.c.body["type"].astext == "investigation.event",
                                    outbox.c.body["data"]["type"].astext
                                    == "investigation.timed_out",
                                )
                            )
                        ).one()
                        assert live["data"] == events[0].payload
                        assert current is not None and current.status == "open"
                        messages = (await session.execute(select(outbox.c.body))).scalars().all()
                        assert (
                            sum(
                                body["type"] == "investigation.finished"
                                and body["data"]["investigation_id"] == str(run.id)
                                for body in messages
                            )
                            == 1
                        )
                    retry = await service.retry(principal, run.id, "retry-after-timeout")
                assert retry.attempt == 2
            finally:
                await transaction.rollback()
    finally:
        await engine.dispose()
