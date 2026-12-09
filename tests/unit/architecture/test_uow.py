from dataclasses import FrozenInstanceError
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.dto.ingest_receipt import IngestReceiptDTO
from src.core.db.uow import UnitOfWork


@pytest.mark.asyncio
@pytest.mark.case(id="INC-ARCH-004")
async def test_uow_shares_session_and_does_not_commit_implicitly() -> None:
    session = AsyncMock(spec=AsyncSession)
    uow = UnitOfWork(session)
    assert uow.incidents.session is session
    assert uow.investigations.session is session
    assert uow.alerts.session is session
    assert uow.receipts.session is session
    assert uow.events.session is session
    assert uow.results.session is session
    assert uow.evidence.session is session
    assert uow.reports.session is session
    session.commit.assert_not_awaited()
    session.rollback.assert_not_awaited()
    await uow.flush()
    session.flush.assert_awaited_once()
    await uow.commit()
    session.commit.assert_awaited_once()
    await uow.rollback()
    session.rollback.assert_awaited_once()


@pytest.mark.case(id="INC-ARCH-005")
def test_receipt_dto_is_a_detached_immutable_snapshot() -> None:
    row = SimpleNamespace(
        id=uuid7(),
        project_id=uuid7(),
        kind="alert",
        status="queued",
        reason=None,
        resource_id=None,
        incident_id=None,
        received_at=datetime.now(UTC),
        processed_at=None,
    )
    dto = IngestReceiptDTO.from_orm(row)
    row.status = "accepted"
    assert dto.status == "queued"
    assert dto.id == row.id
    field = "status"
    with pytest.raises(FrozenInstanceError):
        setattr(dto, field, "rejected")
