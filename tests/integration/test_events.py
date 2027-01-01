import os
from datetime import UTC, datetime
from urllib.parse import urlparse
from uuid import uuid7

import pytest
from aiip_kit.access.checker import FakeAccessChecker
from aiip_kit.access.model import Principal
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from src.api.incidents.dto import CreateIncidentDTO
from src.api.investigations.service import InvestigationService
from src.api.reports.service import ReportService
from src.core.ai.schemas import InvestigationEventIn
from src.core.db.models import InvestigationEvent, outbox
from src.core.db.uow import UnitOfWork
from tests.support.catalog import FakeCatalog
from tests.support.projects import callback_service, incident_service


@pytest.mark.asyncio
@pytest.mark.case(id="INC-AI-005")
async def test_events_pagination_and_report_permission() -> None:
    url = os.environ.get("AIIP_TEST_DATABASE_URL")
    if not url:
        pytest.skip("AIIP_TEST_DATABASE_URL is required")
    if not urlparse(url).path.lstrip("/").startswith("incidents_test"):
        raise RuntimeError("Integration test requires an incidents_test database")
    engine = create_async_engine(url)
    project_id, environment_id, user_id, session_id = (uuid7() for _ in range(4))
    principal = Principal(user_id=user_id, session_id=session_id)
    access = FakeAccessChecker()
    access.allow(project_id, user_id, "incident.manage", "investigation.run", "report.read")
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
                            title="Event replay",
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
                        principal, incident.id, None, "events"
                    )
                async with sessions.begin() as session:
                    for sequence in (1, 2, 3):
                        session.add(
                            InvestigationEvent(
                                investigation_id=run.id,
                                sequence=sequence,
                                event_id=uuid7(),
                                kind="investigation.progress",
                                payload={"sequence": sequence},
                                occurred_at=datetime.now(UTC),
                            )
                        )
                async with sessions() as uow_session:
                    uow = UnitOfWork(uow_session)
                    reports = ReportService(uow, access)
                    first = await reports.events(principal, run.id, after_sequence=0, limit=2)
                    assert [item["sequence"] for item in first.items] == [1, 2]
                    assert first.next_cursor == "2"
                    far = await reports.events(principal, run.id, after_sequence=2**64, limit=2)
                    assert not far.items and far.next_cursor is None
                    second = await reports.events(
                        principal, run.id, after_sequence=int(first.next_cursor), limit=2
                    )
                assert [item["sequence"] for item in second.items] == [3]
                assert second.next_cursor is None
                async with sessions() as uow_session:
                    uow = UnitOfWork(uow_session)
                    ack = await callback_service(uow).event(
                        InvestigationEventIn(
                            schema_version="1.0",
                            event_id=uuid7(),
                            investigation_id=run.id,
                            incident_id=incident.id,
                            sequence=4,
                            type="investigation.progress",
                            occurred_at=datetime.now(UTC),
                            data={"current_step": 1},
                        ).to_dto()
                    )
                assert ack.accepted
                async with sessions() as session:
                    destinations = (
                        (
                            await session.execute(
                                select(outbox.c.destination).where(
                                    outbox.c.body["type"].astext == "investigation.event"
                                )
                            )
                        )
                        .scalars()
                        .all()
                    )
                    assert len(destinations) == 1
                    assert destinations[0]["exchange"] == "incidents.live"
            finally:
                await transaction.rollback()
    finally:
        await engine.dispose()
