import os
from datetime import UTC, datetime
from unittest.mock import AsyncMock, Mock
from urllib.parse import urlparse
from uuid import UUID, uuid7

import pytest
from aiip_kit.access.checker import FakeAccessChecker
from aiip_kit.access.model import Principal
from aiip_kit.api_tokens.reader import ApiTokenInfo, FakeApiTokenReader
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from src.api.receipts.service import ReceiptService
from src.core.db.models import IngestReceipt
from src.core.db.uow import UnitOfWork
from src.core.errors import ReceiptNotFound
from src.core.projects.receipts import DeploymentReceiptStatus


class FakeDeployments:
    def __init__(self, statuses: dict[UUID, DeploymentReceiptStatus]) -> None:
        self.statuses = statuses
        self.called: list[UUID] = []

    async def fetch(self, receipt_id: UUID) -> DeploymentReceiptStatus | None:
        self.called.append(receipt_id)
        return self.statuses.get(receipt_id)


@pytest.mark.asyncio
@pytest.mark.case(id="INC-ALT-005")
async def test_receipt_key_can_only_read_its_project() -> None:
    url = os.environ.get("AIIP_TEST_DATABASE_URL")
    if not url:
        pytest.skip("AIIP_TEST_DATABASE_URL is required")
    if not urlparse(url).path.lstrip("/").startswith("incidents_test"):
        raise RuntimeError("Integration test requires an incidents_test database")
    engine = create_async_engine(url)
    project_id, other_project, token_id, receipt_id = (uuid7() for _ in range(4))
    token = ApiTokenInfo(
        state="active",
        token_id=token_id,
        project_id=project_id,
        environment_id=uuid7(),
        scopes=frozenset({"alert.ingest"}),
        lifecycle_version=1,
        ver=1,
        expires_at=None,
        observed_at_ms=0,
        fresh_until_ms=0,
    )
    other_token = ApiTokenInfo(
        state="active",
        token_id=uuid7(),
        project_id=other_project,
        environment_id=uuid7(),
        scopes=frozenset({"alert.ingest"}),
        lifecycle_version=1,
        ver=1,
        expires_at=None,
        observed_at_ms=0,
        fresh_until_ms=0,
    )

    async def authenticate(authorization: str | None) -> Principal:
        return Principal(user_id=uuid7(), session_id=uuid7())

    try:
        async with engine.connect() as connection:
            transaction = await connection.begin()
            try:
                sessions = async_sessionmaker(
                    bind=connection, join_transaction_mode="create_savepoint"
                )
                async with sessions.begin() as session:
                    session.add(
                        IngestReceipt(
                            id=receipt_id,
                            project_id=project_id,
                            token_id=token_id,
                            kind="alert",
                            status="accepted",
                            received_at=datetime.now(UTC),
                        )
                    )
                async with sessions() as uow_session:
                    uow = UnitOfWork(uow_session)
                    service = ReceiptService(
                        uow,
                        FakeAccessChecker(),
                        FakeApiTokenReader({"ok": token, "other": other_token}),
                        authenticate,
                        deployments=FakeDeployments({}),
                        redis=Mock(eval=AsyncMock(return_value=0)),
                    )
                    view = await service.get(receipt_id, None, "ok")
                    assert view.status == "accepted"
                    with pytest.raises(ReceiptNotFound):
                        await service.get(receipt_id, None, "other")
            finally:
                await transaction.rollback()
    finally:
        await engine.dispose()


@pytest.mark.asyncio
@pytest.mark.case(id="INC-ALT-006")
async def test_deployment_receipt_comes_from_projects() -> None:
    """Своей квитанции нет — статус выкатки читается во внутреннем контуре `projects`."""
    url = os.environ.get("AIIP_TEST_DATABASE_URL")
    if not url:
        pytest.skip("AIIP_TEST_DATABASE_URL is required")
    if not urlparse(url).path.lstrip("/").startswith("incidents_test"):
        raise RuntimeError("Integration test requires an incidents_test database")
    engine = create_async_engine(url)
    project_id, token_id, receipt_id = (uuid7() for _ in range(3))
    token = ApiTokenInfo(
        state="active",
        token_id=token_id,
        project_id=project_id,
        environment_id=uuid7(),
        scopes=frozenset({"deployment.ingest"}),
        lifecycle_version=1,
        ver=1,
        expires_at=None,
        observed_at_ms=0,
        fresh_until_ms=0,
    )

    received_at = datetime.now(UTC)
    deployments = FakeDeployments(
        {
            receipt_id: DeploymentReceiptStatus(
                receipt_id=receipt_id,
                project_id=project_id,
                status="stored",
                created_at=received_at,
            )
        }
    )

    async def authenticate(authorization: str | None) -> Principal:
        return Principal(user_id=uuid7(), session_id=uuid7())

    try:
        async with engine.connect() as connection:
            transaction = await connection.begin()
            try:
                sessions = async_sessionmaker(
                    bind=connection, join_transaction_mode="create_savepoint"
                )
                async with sessions() as uow_session:
                    uow = UnitOfWork(uow_session)
                    service = ReceiptService(
                        uow,
                        FakeAccessChecker(),
                        FakeApiTokenReader({"ok": token}),
                        authenticate,
                        deployments=deployments,
                        redis=Mock(eval=AsyncMock(return_value=0)),
                    )
                    view = await service.get(receipt_id, None, "ok")
                    assert (view.kind, view.status, view.received_at) == (
                        "deployment",
                        "stored",
                        received_at,
                    )
                    with pytest.raises(ReceiptNotFound):
                        await service.get(uuid7(), None, "ok")
            finally:
                await transaction.rollback()
    finally:
        await engine.dispose()
