import asyncio
import os
from collections import Counter
from datetime import UTC, datetime, timedelta
from functools import partial
from unittest.mock import Mock
from urllib.parse import urlparse
from uuid import UUID, uuid7

import pytest
from aiip_kit.access.checker import FakeAccessChecker
from aiip_kit.access.model import Principal
from aiip_kit.messaging.message import MessageV1
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from src.api.reports.service import ReportService
from src.core.db.models import (
    Alert,
    CorrelationSlot,
    Incident,
    IncidentService,
    IngestReceipt,
    Investigation,
    ProjectConfig,
    QuotaCounter,
    TimelineEntry,
    outbox,
)
from src.core.db.uow import UnitOfWork
from src.core.projects.context import HttpProjectContextSource
from src.core.projects.context_dto import ContextServiceDTO
from src.worker.alerts.consumer import handle_alert_command
from src.worker.alerts.service import AlertWorker


async def handle_alert(
    sessions: async_sessionmaker[AsyncSession], message: MessageV1, attempt: int
) -> None:
    async with sessions() as session:
        source = Mock(spec=HttpProjectContextSource)
        assert message.project_id is not None
        source.alert_services.return_value = [
            ContextServiceDTO(
                UUID(key),
                message.project_id,
                UUID(message.data["environment_id"]),
                "checkout",
                [],
                datetime.now(UTC),
            )
            for key in message.data["payload"].get("service_ids", [])
        ]
        await handle_alert_command(AlertWorker(UnitOfWork(session), source), message, attempt)


def _alert_command(
    project_id, environment_id, token_id, receipt_id, source_event_id, now
) -> MessageV1:
    return MessageV1.command(
        "alert.received",
        "ingest",
        {
            "receipt_id": str(receipt_id),
            "token_id": str(token_id),
            "environment_id": str(environment_id),
            "format": "aiip",
            "payload": {
                "source": "prometheus",
                "source_event_id": source_event_id,
                "project_id": str(project_id),
                "environment_id": str(environment_id),
                "service_ids": [],
                "severity": "high",
                "title": "CPU high",
                "started_at": now.isoformat(),
                "labels": {"alertname": "CPUHigh"},
            },
            "received_at": now.isoformat(),
        },
        project_id=project_id,
    )


@pytest.mark.asyncio
@pytest.mark.case(id="INC-ALT-011")
async def test_concurrent_deliveries_share_quota_and_creation_events() -> None:
    engine = create_async_engine(os.environ["AIIP_TEST_DATABASE_URL"])
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    project, environment, token, service = (uuid7() for _ in range(4))
    now = datetime.now(UTC)

    def command(event: str) -> MessageV1:
        message = _alert_command(project, environment, token, uuid7(), event, now)
        message.data["payload"]["service_ids"] = [str(service)]
        return message

    try:
        async with sessions.begin() as session:
            session.add(
                ProjectConfig(project_id=project, version=1, snapshot={"alert_daily_limit": 2})
            )

        invalid = command("bad-service")
        source = Mock(spec=HttpProjectContextSource)
        source.alert_services.return_value = [
            ContextServiceDTO(service, project, uuid7(), "foreign", [], now)
        ]
        async with sessions() as session:
            await handle_alert_command(AlertWorker(UnitOfWork(session), source), invalid, 1)
        first = command("same")
        replay = first.model_copy(update={"message_id": uuid7()})
        await asyncio.gather(
            *(handle_alert(sessions, msg, 1) for msg in (first, replay, command("same")))
        )
        await asyncio.gather(*(handle_alert(sessions, command(str(i)), 1) for i in range(3)))

        async with sessions() as session:
            receipts = list(await session.scalars(select(IngestReceipt)))
            assert Counter((r.status, r.reason) for r in receipts) == {
                ("accepted", None): 2,
                ("duplicate", None): 1,
                ("rejected", "daily_quota_exceeded"): 2,
                ("rejected", "invalid_service_id"): 1,
            }
            incident = (await session.scalars(select(Incident))).one()
            assert incident.display_number == 1
            linked = [r for r in receipts if r.status != "rejected"]
            assert {r.incident_id for r in linked} == {incident.id}
            alerts = list(await session.scalars(select(Alert)))
            assert len(alerts) == 2
            assert {r.resource_id for r in linked} == {a.id for a in alerts}
            assert (await session.scalars(select(QuotaCounter.used))).one() == 2
            link = (await session.scalars(select(IncidentService))).one()
            assert (link.service_id, link.name_snapshot) == (service, "checkout")
            assert (await session.scalars(select(TimelineEntry.incident_id))).one() == incident.id
            assert await session.scalar(select(func.count()).select_from(outbox)) == 2
    finally:
        await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.case(id="INC-ALT-003")
async def test_alert_deduplication_and_new_episode() -> None:
    url = os.environ.get("AIIP_TEST_DATABASE_URL")
    if not url:
        pytest.skip("AIIP_TEST_DATABASE_URL is required")
    if not urlparse(url).path.lstrip("/").startswith("incidents_test"):
        raise RuntimeError("Integration test requires an incidents_test database")
    engine = create_async_engine(url)
    project_id, environment_id, token_id = (uuid7() for _ in range(3))
    now = datetime.now(UTC)

    def command(receipt_id: str, source_event_id: str) -> MessageV1:
        return MessageV1.command(
            "alert.received",
            "ingest",
            {
                "receipt_id": receipt_id,
                "token_id": str(token_id),
                "environment_id": str(environment_id),
                "format": "aiip",
                "payload": {
                    "source": "prometheus",
                    "source_event_id": source_event_id,
                    "project_id": str(project_id),
                    "environment_id": str(environment_id),
                    "service_ids": [],
                    "severity": "high",
                    "title": "CPU high",
                    "started_at": now.isoformat(),
                    "labels": {"alertname": "CPUHigh"},
                },
                "received_at": now.isoformat(),
            },
            project_id=project_id,
        )

    try:
        async with engine.connect() as connection:
            transaction = await connection.begin()
            try:
                sessions = async_sessionmaker(
                    bind=connection, join_transaction_mode="create_savepoint"
                )
                handle = partial(handle_alert, sessions)
                receipt1, receipt2, receipt3 = (str(uuid7()) for _ in range(3))
                first = command(receipt1, "event-1")
                await handle(first, 1)
                await handle(first, 2)
                await handle(command(receipt2, "event-1"), 1)
                async with sessions() as session:
                    accepted = await session.get(IngestReceipt, receipt1)
                    duplicate = await session.get(IngestReceipt, receipt2)
                    assert accepted is not None and accepted.status == "accepted"
                    assert duplicate is not None and duplicate.status == "duplicate"
                    assert accepted.incident_id == duplicate.incident_id
                async with sessions.begin() as session:
                    slot = await session.scalar(
                        select(CorrelationSlot).where(CorrelationSlot.project_id == project_id)
                    )
                    assert slot is not None
                    slot.episode_until = now - timedelta(seconds=1)
                await handle(command(receipt3, "event-2"), 1)
                async with sessions() as session:
                    later = await session.get(IngestReceipt, receipt3)
                    assert later is not None and later.status == "accepted"
                    assert later.incident_id != accepted.incident_id
            finally:
                await transaction.rollback()
    finally:
        await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.case(id="INC-ALT-007")
async def test_matching_rule_autostarts_only_one_active_investigation() -> None:
    url = os.environ.get("AIIP_TEST_DATABASE_URL")
    if not url:
        pytest.skip("AIIP_TEST_DATABASE_URL is required")
    if not urlparse(url).path.lstrip("/").startswith("incidents_test"):
        raise RuntimeError("Integration test requires an incidents_test database")
    engine = create_async_engine(url)
    project_id, environment_id, token_id = (uuid7() for _ in range(3))
    now = datetime.now(UTC)
    try:
        async with engine.connect() as connection:
            transaction = await connection.begin()
            try:
                sessions = async_sessionmaker(
                    bind=connection, join_transaction_mode="create_savepoint"
                )
                async with sessions.begin() as session:
                    session.add(
                        ProjectConfig(
                            project_id=project_id,
                            version=1,
                            snapshot={
                                "rules": [
                                    {
                                        "id": str(uuid7()),
                                        "priority": 10,
                                        "match": {"labels": {"alertname": "CPUHigh"}},
                                        "correlation": {
                                            "keys": ["alertname"],
                                            "window_seconds": 900,
                                        },
                                        "autostart": {
                                            "enabled": True,
                                            "cooldown_seconds": 60,
                                            "min_severity": "high",
                                        },
                                    }
                                ],
                                "budgets": {
                                    "max_investigations_per_day": 5,
                                    "max_incidents_per_hour": 5,
                                    "agent_budget": {
                                        "max_steps": 20,
                                        "max_tool_calls": 40,
                                        "timeout_seconds": 1200,
                                    },
                                },
                            },
                        )
                    )
                handle = partial(handle_alert, sessions)
                for number in (1, 2):
                    command = MessageV1.command(
                        "alert.received",
                        "ingest",
                        {
                            "receipt_id": str(uuid7()),
                            "token_id": str(token_id),
                            "environment_id": str(environment_id),
                            "format": "aiip",
                            "payload": {
                                "source": "prometheus",
                                "source_event_id": f"event-{number}",
                                "project_id": str(project_id),
                                "environment_id": str(environment_id),
                                "service_ids": [],
                                "severity": "high",
                                "title": "CPU high",
                                "started_at": now.isoformat(),
                                "labels": {"alertname": "CPUHigh", "pod": str(number)},
                            },
                            "received_at": now.isoformat(),
                        },
                        project_id=project_id,
                        lifecycle_version=1,
                    )
                    if number == 1:
                        trigger_id = command.message_id
                    await handle(command, 1)
                async with sessions() as session:
                    incidents = (
                        await session.scalars(
                            select(Incident).where(Incident.project_id == project_id)
                        )
                    ).all()
                    runs = (
                        await session.scalars(
                            select(Investigation).where(Investigation.project_id == project_id)
                        )
                    ).all()
                    assert len(incidents) == 1
                    assert incidents[0].status == "investigating"
                    assert len(runs) == 1 and runs[0].status == "pending"
                    entry = (
                        await session.scalars(
                            select(TimelineEntry).where(
                                TimelineEntry.event_type == "investigation.created"
                            )
                        )
                    ).one()
                    assert entry.investigation_id == runs[0].id
                    updates = (
                        await session.execute(
                            select(outbox.c.body, outbox.c.destination).where(
                                outbox.c.body["type"].astext.in_(
                                    ["investigation.created", "incident.updated"]
                                )
                            )
                        )
                    ).one()
                    assert updates.body["type"] == "incident.updated"
                    assert updates.destination["exchange"] == "incidents.live"
                    assert updates.body["causation_id"] == str(trigger_id)
                    start_request = runs[0].snapshot["start_request"]
                    assert start_request["investigation_id"] == str(runs[0].id)
                    assert start_request["incident_id"] == str(incidents[0].id)
                    assert start_request["alert_summary"] == "CPU high"
                    assert start_request["service_ids"] == []
                    assert start_request["budget"] == runs[0].budget
                    assert start_request["detected_at"] == now.isoformat()
                user_id, session_id = uuid7(), uuid7()
                access = FakeAccessChecker()
                access.allow(project_id, user_id, "project.read")
                async with sessions() as uow_session:
                    uow = UnitOfWork(uow_session)
                    reports = ReportService(uow, access)
                    principal = Principal(user_id=user_id, session_id=session_id)
                    first_page = await reports.alerts(principal, incidents[0].id, 1, None)
                    assert len(first_page.items) == 1
                    assert first_page.next_cursor is not None
                    second_page = await reports.alerts(
                        principal, incidents[0].id, 1, first_page.next_cursor
                    )
                assert len(second_page.items) == 1
                assert second_page.next_cursor is None
                assert first_page.items[0].id != second_page.items[0].id
            finally:
                await transaction.rollback()
    finally:
        await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.case(id="INC-ALT-008")
async def test_expired_receipt_can_be_processed_by_fresh_delivery() -> None:
    url = os.environ.get("AIIP_TEST_DATABASE_URL")
    if not url:
        pytest.skip("AIIP_TEST_DATABASE_URL is required")
    if not urlparse(url).path.lstrip("/").startswith("incidents_test"):
        raise RuntimeError("Integration test requires an incidents_test database")
    engine = create_async_engine(url)
    project_id, environment_id, token_id, receipt_id = (uuid7() for _ in range(4))
    now = datetime.now(UTC)
    try:
        async with engine.connect() as connection:
            transaction = await connection.begin()
            try:
                sessions = async_sessionmaker(
                    bind=connection, join_transaction_mode="create_savepoint"
                )
                handle = partial(handle_alert, sessions)
                command = _alert_command(
                    project_id, environment_id, token_id, receipt_id, "event-1", now
                )
                expired = command.model_copy(update={"expires_at": now - timedelta(seconds=1)})
                await handle(expired, 1)
                async with sessions() as session:
                    receipt = await session.get(IngestReceipt, receipt_id)
                    assert receipt is not None and receipt.reason == "expired"
                await handle(
                    _alert_command(
                        project_id, environment_id, token_id, receipt_id, "event-1", now
                    ),
                    1,
                )
                async with sessions() as session:
                    receipt = await session.get(IngestReceipt, receipt_id)
                    assert receipt is not None and receipt.status == "accepted"
                    assert receipt.reason is None
                    assert receipt.incident_id is not None
            finally:
                await transaction.rollback()
    finally:
        await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.case(id="INC-ALT-009")
async def test_resolved_incident_does_not_continue_correlation_slot() -> None:
    url = os.environ.get("AIIP_TEST_DATABASE_URL")
    if not url:
        pytest.skip("AIIP_TEST_DATABASE_URL is required")
    if not urlparse(url).path.lstrip("/").startswith("incidents_test"):
        raise RuntimeError("Integration test requires an incidents_test database")
    engine = create_async_engine(url)
    project_id, environment_id, token_id = (uuid7() for _ in range(3))
    now = datetime.now(UTC)
    try:
        async with engine.connect() as connection:
            transaction = await connection.begin()
            try:
                sessions = async_sessionmaker(
                    bind=connection, join_transaction_mode="create_savepoint"
                )
                handle = partial(handle_alert, sessions)
                first_id, next_id = uuid7(), uuid7()
                await handle(
                    _alert_command(project_id, environment_id, token_id, first_id, "one", now),
                    1,
                )
                async with sessions.begin() as session:
                    first = await session.get(IngestReceipt, first_id)
                    assert first is not None and first.incident_id is not None
                    incident = await session.get(Incident, first.incident_id)
                    assert incident is not None
                    incident.status = "resolved"
                await handle(
                    _alert_command(project_id, environment_id, token_id, next_id, "two", now),
                    1,
                )
                async with sessions() as session:
                    first = await session.get(IngestReceipt, first_id)
                    later = await session.get(IngestReceipt, next_id)
                    slot = await session.scalar(
                        select(CorrelationSlot).where(CorrelationSlot.project_id == project_id)
                    )
                    assert first is not None and later is not None and slot is not None
                    assert later.status == "accepted"
                    assert later.incident_id != first.incident_id
                    assert slot.incident_id == later.incident_id
                    original = await session.get(Incident, first.incident_id)
                    assert original is not None and original.status == "resolved"
            finally:
                await transaction.rollback()
    finally:
        await engine.dispose()
