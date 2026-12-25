import json
import os
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from uuid import uuid7

import httpx
import pytest
from aiip_kit.access.checker import FakeAccessChecker
from aiip_kit.access.model import Principal
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from src.api.incidents.dto import CreateIncidentDTO
from src.api.investigations.service import InvestigationService
from src.core.ai.client import FakeAiClient, HttpAiClient
from src.core.ai.schemas import AIResultIn
from src.core.db.models import Incident, Investigation
from src.core.db.uow import UnitOfWork
from src.worker.dispatch import DispatchWorker
from tests.support.catalog import FakeCatalog
from tests.support.projects import callback_service, incident_service


@pytest.mark.asyncio
@pytest.mark.case(id="INC-AI-006")
async def test_start_retries_use_creation_snapshot_and_retry_gets_new_snapshot() -> None:
    engine = create_async_engine(os.environ["AIIP_TEST_DATABASE_URL"])
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    project_id, environment_id, original_service, new_service = (uuid7() for _ in range(4))
    principal = Principal(user_id=uuid7(), session_id=uuid7())
    access = FakeAccessChecker()
    access.allow(
        project_id, principal.user_id, "project.read", "incident.manage", "investigation.run"
    )
    async with sessions() as uow_session:
        uow = UnitOfWork(uow_session)
        incidents = incident_service(uow, access, catalog=FakeCatalog())
        investigations = InvestigationService(uow, access)
        sent: list[dict] = []
        keys: list[str] = []
        try:
            incident = await incidents.create(
                principal,
                CreateIncidentDTO(
                    title="Original title",
                    project_id=project_id,
                    environment_id=environment_id,
                    service_ids=[original_service],
                    severity="high",
                    detected_at=datetime.now(UTC),
                ),
                "Bearer test",
            )
            run = await investigations.start(principal, incident.id, "private note", "snapshot")
            # Меняется даже карточка до первой отправки: снимок принадлежит попытке.
            changed = await incidents.patch(
                principal,
                incident.id,
                {"title": "Before first send", "service_ids": [new_service]},
                version=2,
                authorization="Bearer test",
            )

            async def token(action: str) -> str:
                return "test-service-token"

            async def ai(request: httpx.Request) -> httpx.Response:
                if request.method == "GET":
                    return httpx.Response(404)
                payload = json.loads(request.content)
                sent.append(payload)
                keys.append(request.headers["Idempotency-Key"])
                # HTTP выполняется после commit lease и полного снимка.
                async with sessions() as session:
                    stored = await session.get(Investigation, run.id)
                    assert stored is not None
                    assert stored.snapshot["start_request"] == payload
                if len(sent) == 1:
                    raise httpx.ReadTimeout("Lost Start response", request=request)
                return httpx.Response(
                    202, json={"investigation_id": str(run.id), "status": "pending"}
                )

            async with httpx.AsyncClient(transport=httpx.MockTransport(ai)) as http:
                callbacks = callback_service(uow)
                worker = DispatchWorker(uow, HttpAiClient(http, "http://ai", token), callbacks)
                assert await worker.run_once()
                await incidents.patch(
                    principal,
                    incident.id,
                    {"title": "After lost response", "service_ids": []},
                    version=changed.version,
                    authorization="Bearer test",
                )
                async with sessions.begin() as session:
                    stored = await session.get(Investigation, run.id)
                    assert stored is not None
                    stored.next_start_at = datetime.now(UTC) - timedelta(seconds=1)
                assert await worker.run_once()
                assert len(sent) == 2
                assert sent[0] == sent[1]
                assert sent[0]["alert_summary"] == "Original title"
                assert sent[0]["service_ids"] == [str(original_service)]
                assert sent[0]["budget"] == asdict(run.budget)
                assert keys == [str(run.id), str(run.id)]
                await callbacks.result(
                    AIResultIn(
                        schema_version="1.0",
                        event_id=uuid7(),
                        investigation_id=run.id,
                        incident_id=incident.id,
                        status="failed",
                        finished_at=datetime.now(UTC),
                        report=None,
                        hypotheses=[],
                        evidence=[],
                        timeline=[],
                        error="No evidence",
                    ).to_dto()
                )
                retried = await investigations.retry(principal, run.id, "snapshot-retry")
                async with sessions() as session:
                    old = await session.get(Investigation, run.id)
                    new = await session.get(Investigation, retried.id)
                    assert old is not None and new is not None
                    assert old.context_note == new.context_note == "private note"
                    assert "private note" not in json.dumps([sent, new.snapshot])
                    assert old.snapshot["start_request"] == sent[0]
                    payload = new.snapshot["start_request"]
                    assert payload["investigation_id"] == str(retried.id)
                    assert payload["parent_investigation_id"] == str(run.id)
                    assert payload["attempt"] == 2
                    assert payload["alert_summary"] == "After lost response"
                    assert payload["service_ids"] == []
        finally:
            await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.case(id="INC-AI-007")
@pytest.mark.parametrize("snapshot", [{}, {"start_request": {"investigation_id": "wrong"}}])
async def test_invalid_start_snapshot_does_not_send_or_claim(snapshot: dict) -> None:
    engine = create_async_engine(os.environ["AIIP_TEST_DATABASE_URL"])
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    project_id, incident_id, run_id = (uuid7() for _ in range(3))
    try:
        async with sessions.begin() as session:
            session.add(
                Incident(
                    id=incident_id,
                    project_id=project_id,
                    environment_id=uuid7(),
                    display_number=1,
                    title="Current data must not replace a missing snapshot",
                    severity="high",
                    source="manual",
                    status="investigating",
                    detected_at=datetime.now(UTC),
                )
            )
            await session.flush()
            session.add(
                Investigation(
                    id=run_id,
                    incident_id=incident_id,
                    project_id=project_id,
                    attempt=1,
                    snapshot=snapshot,
                    created_at=datetime.now(UTC),
                )
            )
        ai = FakeAiClient()
        async with sessions() as uow_session:
            uow = UnitOfWork(uow_session)
            worker = DispatchWorker(uow, ai, callback_service(uow))
            with pytest.raises(ValueError, match="снимка Start"):
                await worker.run_once()
        assert not ai.starts
        async with sessions() as session:
            row = await session.get(Investigation, run_id)
            assert row is not None
            assert row.admission_state == "not_sent"
            assert row.lease_token is None
            assert row.lease_until is None
    finally:
        await engine.dispose()
