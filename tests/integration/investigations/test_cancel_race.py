import asyncio
import os
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid7

import pytest
from aiip_kit.access.checker import FakeAccessChecker
from aiip_kit.access.model import Principal
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from src.api.investigations.dto import CancelAckDTO
from src.api.investigations.service import InvestigationService
from src.core.ai.dto import ExecutionBudgetDTO, InvestigationDetailsDTO, StartRequestDTO
from src.core.ai.schemas import AIResultIn
from src.core.db.dto.dispatch import CancelClaim
from src.core.db.models import Incident, Investigation, RcaReport, outbox
from src.core.db.repositories.dispatch import DispatchRepository
from src.core.db.repositories.investigation import InvestigationRepository
from src.core.db.uow import UnitOfWork
from tests.support.ai import result_payload
from tests.support.projects import callback_service


@pytest.mark.asyncio
@pytest.mark.case(id="INC-INV-004")
@pytest.mark.parametrize(
    ("action", "concurrent_write"),
    [
        ("cancel", "admission"),
        ("cancel", "terminal"),
        ("retry", "terminal"),
        ("cancel_reply", "terminal"),
    ],
)
async def test_commands_reload_state_after_incident_lock(
    monkeypatch: pytest.MonkeyPatch, action: str, concurrent_write: str
) -> None:
    engine = create_async_engine(os.environ["AIIP_TEST_DATABASE_URL"])
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    project_id, incident_id, run_id = (uuid7() for _ in range(3))
    environment_id = uuid7()
    detected_at = datetime.now(UTC)
    start_request = StartRequestDTO(
        investigation_id=run_id,
        incident_id=incident_id,
        project_id=project_id,
        environment_id=environment_id,
        service_ids=(),
        detected_at=detected_at,
        alert_summary="Race",
        budget=ExecutionBudgetDTO(max_steps=20, max_tool_calls=40, timeout_seconds=1200),
        attempt=1,
        parent_investigation_id=None,
    ).to_payload()
    principal = Principal(user_id=uuid7(), session_id=uuid7())
    access = FakeAccessChecker()
    access.allow(project_id, principal.user_id, "investigation.run")
    read = asyncio.Event()
    resume = asyncio.Event()
    original_get = InvestigationRepository.get
    reads = 0
    operation: asyncio.Task[CancelAckDTO | InvestigationDetailsDTO | None] | None = None
    lease_token = uuid7()

    async def perform() -> CancelAckDTO | InvestigationDetailsDTO | None:
        async with sessions() as uow_session:
            uow = UnitOfWork(uow_session)
            service = InvestigationService(uow, access)
            if action == "retry":
                return await service.retry(principal, run_id, "retry-race")
            if action == "cancel":
                return await service.cancel(principal, run_id)
        async with sessions.begin() as session:
            row = await session.get(Investigation, run_id)
            assert row is not None
            read.set()
            await resume.wait()
            return_value = await DispatchRepository(session).apply_cancel(
                CancelClaim(run_id, lease_token, "unknown"), delivered=False, not_found=True
            )
            assert return_value is None
        return None

    async def synchronized_get(
        repo: InvestigationRepository, investigation_id: UUID, *, lock: bool = False
    ) -> Investigation | None:
        nonlocal reads
        row = await original_get(repo, investigation_id, lock=lock)
        if asyncio.current_task() is operation and not lock:
            reads += 1
            # Первое чтение определяет проект в отдельной транзакции, второе
            # загружает ORM-объект внутри транзакции команды.
            if reads == 2:
                read.set()
                await resume.wait()
        return row

    try:
        async with sessions.begin() as session:
            session.add(
                Incident(
                    id=incident_id,
                    project_id=project_id,
                    environment_id=environment_id,
                    display_number=1,
                    title="Race",
                    severity="high",
                    status="investigating",
                    source="manual",
                    detected_at=detected_at,
                )
            )
            await session.flush()
            session.add(
                Investigation(
                    id=run_id,
                    incident_id=incident_id,
                    project_id=project_id,
                    attempt=1,
                    snapshot={"lifecycle_version": 1, "start_request": start_request},
                    budget=start_request["budget"],
                    created_at=datetime.now(UTC),
                    admission_state="unknown" if action == "cancel_reply" else "not_sent",
                    lease_token=lease_token if action == "cancel_reply" else None,
                    cancel_requested_at=datetime.now(UTC) if action == "cancel_reply" else None,
                    deadline=(
                        datetime.now(UTC) - timedelta(seconds=1)
                        if action == "cancel_reply"
                        else None
                    ),
                )
            )
        monkeypatch.setattr(InvestigationRepository, "get", synchronized_get)
        async with asyncio.timeout(10):
            operation = asyncio.create_task(perform())
            await read.wait()
            if concurrent_write == "admission":
                async with sessions.begin() as session:
                    claim = await DispatchRepository(session).claim_start()
                    assert claim is not None and claim.investigation_id == run_id
            else:
                async with sessions() as uow_session:
                    uow = UnitOfWork(uow_session)
                    ack = await callback_service(uow).result(
                        AIResultIn.model_validate(result_payload(incident_id, run_id)).to_dto()
                    )
                assert ack.accepted
            resume.set()
            result = await operation
        async with sessions() as session:
            run = await session.get(Investigation, run_id)
            incident = await session.get(Incident, incident_id)
            assert run is not None and incident is not None
            messages = list(await session.scalars(select(outbox.c.body)))
            finished = [body for body in messages if body["type"] == "investigation.finished"]
            if concurrent_write == "admission":
                assert isinstance(result, CancelAckDTO)
                assert result.status == run.status == "pending"
                assert run.admission_state == "unknown"
                assert run.cancel_requested_at is not None
                assert incident.status == "investigating"
                assert finished == []
            else:
                assert run.status == "completed"
                if action == "retry":
                    assert isinstance(result, InvestigationDetailsDTO)
                    assert result.id != run_id and result.attempt == 2
                    assert incident.status == "investigating"
                else:
                    assert incident.status == "awaiting_review"
                    if action == "cancel":
                        assert isinstance(result, CancelAckDTO) and result.status == "completed"
                assert (run.cancel_requested_at is not None) == (action == "cancel_reply")
                assert len(finished) == 1
                report = await session.get(RcaReport, run_id)
                assert report is not None and report.summary == "Original RCA"
    finally:
        resume.set()
        if operation is not None and not operation.done():
            operation.cancel()
            await asyncio.gather(operation, return_exceptions=True)
        await engine.dispose()
