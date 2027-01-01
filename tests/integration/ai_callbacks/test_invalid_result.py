import os
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid7

import httpx
import pytest
from aiip_kit.service_auth.fake import FakeServiceTokenVerifier
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from src.api.auth import CallbackAuth
from src.core.ai.callbacks import CallbackService
from src.core.ai.client import FakeAiClient
from src.core.db.models import (
    Evidence,
    Hypothesis,
    Incident,
    Investigation,
    InvestigationEvent,
    InvestigationResult,
    RcaReport,
    TimelineEntry,
    outbox,
)
from src.core.db.uow import UnitOfWork
from src.worker.dispatch import DispatchWorker
from tests.support.ai import malformed_result, result_payload
from tests.support.app import app_with_dependencies
from tests.support.projects import callback_service


async def seed_result_target(
    sessions: async_sessionmaker[AsyncSession], payload: dict
) -> tuple[UUID, UUID]:
    incident_id, run_id = UUID(payload["incident_id"]), UUID(payload["investigation_id"])
    project_id = uuid7()
    async with sessions.begin() as session:
        session.add(
            Incident(
                id=incident_id,
                project_id=project_id,
                environment_id=uuid7(),
                display_number=1,
                title="AI result",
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
                snapshot={"lifecycle_version": 1},
                admission_state="admitted",
                created_at=datetime.now(UTC),
                deadline=datetime.now(UTC) + timedelta(minutes=5),
            )
        )
    return incident_id, run_id


@pytest.mark.asyncio
@pytest.mark.case(id="INC-AI-011")
@pytest.mark.parametrize(
    "kind",
    [
        "missing_report",
        "empty_root_cause",
        "missing_cause",
        "unproven_report",
        "report_incident",
        "unknown_evidence",
        "duplicate_evidence",
        "bad_date",
        "bad_source",
        "long_hypothesis_title",
        "long_evidence_title",
        "long_timeline_title",
        "long_event_type",
    ],
)
@pytest.mark.parametrize("transport", ["http", "readback"])
async def test_invalid_result_does_not_persist_terminal_or_artifacts(
    kind: str, transport: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = malformed_result(kind)
    engine = create_async_engine(os.environ["AIIP_TEST_DATABASE_URL"])
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        incident_id, run_id = await seed_result_target(sessions, payload)
        if transport == "http":
            app = app_with_dependencies(
                monkeypatch,
                {
                    CallbackAuth: CallbackAuth(FakeServiceTokenVerifier("main-ai-sink")),
                },
                sessions=sessions,
                request_services={CallbackService: callback_service},
            )
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://test",
            ) as client:
                response = await client.post(
                    "/internal/v1/ai/results",
                    json=payload,
                    headers={
                        "Authorization": (
                            "Bearer fake-service-token:ai-backend:main-ai-sink:incidents.ai.results"
                        )
                    },
                )
                assert response.status_code == 422, response.text
        else:
            ai = FakeAiClient()
            ai.results[run_id] = payload
            async with sessions() as session:
                uow = UnitOfWork(session)
                assert await DispatchWorker(uow, ai, callback_service(uow)).run_once()
        async with sessions() as session:
            run = await session.get(Investigation, run_id)
            incident = await session.get(Incident, incident_id)
            assert run is not None and run.status == "pending" and run.finished_at is None
            assert (
                incident is not None
                and incident.status == "investigating"
                and incident.version == 1
            )
            for model in (
                Evidence,
                Hypothesis,
                InvestigationEvent,
                InvestigationResult,
                RcaReport,
                TimelineEntry,
            ):
                assert await session.scalar(select(func.count()).select_from(model)) == 0
            assert await session.scalar(select(func.count()).select_from(outbox)) == 0
    finally:
        await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.case(id="INC-AI-012")
@pytest.mark.parametrize("status", ["completed", "inconclusive"])
async def test_complete_result_graph_is_persisted_atomically(
    status: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = result_payload()
    payload["status"] = payload["report"]["outcome"] = status
    source_type = "elasticsearch" if status == "completed" else "docker"
    payload["evidence"][0]["source"]["source_type"] = source_type
    payload["timeline"][0]["source"]["source_type"] = source_type
    engine = create_async_engine(os.environ["AIIP_TEST_DATABASE_URL"])
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        incident_id, run_id = await seed_result_target(sessions, payload)
        app = app_with_dependencies(
            monkeypatch,
            {
                CallbackAuth: CallbackAuth(FakeServiceTokenVerifier("main-ai-sink")),
            },
            sessions=sessions,
            request_services={
                CallbackService: lambda uow: callback_service(uow),
            },
        )
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            forbidden = await client.post(
                "/internal/v1/ai/results",
                json=payload,
                headers={
                    "Authorization": (
                        "Bearer fake-service-token:other:main-ai-sink:incidents.ai.results"
                    )
                },
            )
            assert forbidden.status_code == 403
            response = await client.post(
                "/internal/v1/ai/results",
                json=payload,
                headers={
                    "Authorization": (
                        "Bearer fake-service-token:ai-backend:main-ai-sink:incidents.ai.results"
                    )
                },
            )
            assert response.status_code == 202, response.text
            assert response.json() == {"accepted": True, "deduplicated": False}
        async with sessions() as session:
            run = await session.get(Investigation, run_id)
            incident = await session.get(Incident, incident_id)
            assert run is not None and run.status == status
            assert incident is not None and incident.status == "awaiting_review"
            for model in (Evidence, Hypothesis, RcaReport, InvestigationResult):
                assert await session.scalar(select(func.count()).select_from(model)) == 1
            # Полученная AI-запись и техническая веха окончания расследования.
            assert await session.scalar(select(func.count()).select_from(TimelineEntry)) == 2
            evidence = await session.scalar(select(Evidence))
            assert evidence is not None
            assert evidence.kind == source_type
            assert evidence.data["hypothesis_ids"] == payload["evidence"][0]["hypothesis_ids"]
            result = await session.get(InvestigationResult, run_id)
            assert result is not None
            assert result.payload["timeline"][0]["source"]["source_type"] == source_type
            assert result.payload["report"]["evidence_ids"] == payload["report"]["evidence_ids"]
            assert await session.scalar(select(func.count()).select_from(outbox)) == 2
    finally:
        await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.case(id="INC-AI-018")
async def test_progress_reordered_across_tool_calls(monkeypatch: pytest.MonkeyPatch) -> None:
    engine = create_async_engine(os.environ["AIIP_TEST_DATABASE_URL"])
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        incident_id, run_id = await seed_result_target(sessions, result_payload())
        app = app_with_dependencies(
            monkeypatch,
            {CallbackAuth: CallbackAuth(FakeServiceTokenVerifier("main-ai-sink"))},
            sessions=sessions,
            request_services={CallbackService: lambda uow: callback_service(uow)},
        )
        first = {"tool_call_id": str(uuid7()), "tool_name": "search_logs"}
        second = {"tool_call_id": str(uuid7()), "tool_name": "get_metrics"}
        events = [
            ("tool.started", {**first, "input_summary": "logs"}),
            ("tool.completed", {**first, "duration_ms": 1, "output_summary": "ok"}),
            ("investigation.progress", {"step": 2, "tool_calls_count": 1, "summary": "ok"}),
            ("tool.started", {**second, "input_summary": "metrics"}),
            ("tool.failed", {**second, "error_code": "tool_error", "message": "unavailable"}),
            ("investigation.progress", {"step": 4, "tool_calls_count": 2, "summary": "partial"}),
        ]
        bodies = [
            {
                "schema_version": "1.0",
                "event_id": str(uuid7()),
                "investigation_id": str(run_id),
                "incident_id": str(incident_id),
                "sequence": sequence,
                "type": kind,
                "occurred_at": datetime.now(UTC).isoformat(),
                "data": data,
            }
            for sequence, (kind, data) in enumerate(events, 1)
        ]
        path = "/internal/v1/ai/events"
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            headers={
                "Authorization": (
                    "Bearer fake-service-token:ai-backend:main-ai-sink:incidents.ai.events"
                )
            },
        ) as client:
            forbidden = await client.post(
                path,
                json=bodies[0],
                headers={
                    "Authorization": (
                        "Bearer fake-service-token:other:main-ai-sink:incidents.ai.events"
                    )
                },
            )
            assert forbidden.status_code == 403
            for index in (5, 0, 1, 3, 4, 2, 0):
                response = await client.post(path, json=bodies[index])
                assert response.status_code == 202, response.text
                assert response.json()["accepted"] or response.json()["deduplicated"]
            assert response.json() == {"accepted": False, "deduplicated": True}
        async with sessions() as session:
            run = await session.get(Investigation, run_id)
            assert run is not None
            assert (run.current_step, run.tool_calls_count) == (4, 2)
            assert await session.scalar(select(func.count()).select_from(InvestigationEvent)) == 6
    finally:
        await engine.dispose()
