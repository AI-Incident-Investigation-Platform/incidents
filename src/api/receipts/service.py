from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from uuid import UUID

from aiip_kit.access.checker import AccessChecker
from aiip_kit.access.model import Principal
from aiip_kit.api_tokens.reader import ApiTokenInfo, ApiTokenReader
from aiip_kit.errors import NotAuthenticatedError, PermissionDeniedError
from aiip_kit.rate_limit import Budget, spend
from redis.asyncio import Redis

from src.core.db.dto.ingest_receipt import IngestReceiptDTO
from src.core.db.uow import UnitOfWork
from src.core.errors import ReceiptNotFound
from src.core.projects.receipts import ProjectReceipts

Authenticate = Callable[[str | None], Awaitable[Principal]]


class ReceiptService:
    def __init__(
        self,
        uow: UnitOfWork,
        access: AccessChecker,
        tokens: ApiTokenReader,
        authenticate: Authenticate,
        deployments: ProjectReceipts,
        redis: Redis,
    ) -> None:
        self._redis = redis
        self.uow = uow
        self._access = access
        self._tokens = tokens
        self._authenticate = authenticate
        self._deployments = deployments

    async def get(
        self, receipt_id: UUID, access_token: str | None, ingest_key: str | None
    ) -> IngestReceiptDTO:
        token = None
        principal = None
        if ingest_key:
            token = await self._tokens.resolve(ingest_key)
            if (
                token is None
                or token.state != "active"
                or (token.expires_at is not None and token.expires_at <= datetime.now(UTC))
            ):
                raise NotAuthenticatedError
            if not ({"alert.ingest", "deployment.ingest"} & token.scopes):
                raise PermissionDeniedError("ingest.receipt.read")
            await spend(self._redis, f"project:{token.project_id}", Budget.RECEIPT)
        else:
            principal = await self._authenticate(access_token)
        receipt = await self.uow.receipts.view(receipt_id)
        await self.uow.rollback()
        if receipt is None:
            return await self._deployment_receipt(receipt_id, token, principal)
        project_id = receipt.project_id
        if token is not None:
            if token.project_id != project_id:
                raise ReceiptNotFound
        elif principal is not None:
            await self._access.require(principal, project_id, "project.read")
        return receipt

    async def _deployment_receipt(
        self, receipt_id: UUID, token: ApiTokenInfo | None, principal: Principal | None
    ) -> IngestReceiptDTO:
        """Выкатки обрабатывает `projects`; квитанция приходит из его внутреннего контура."""
        status = await self._deployments.fetch(receipt_id)
        if status is None:
            raise ReceiptNotFound
        if token is not None and token.project_id != status.project_id:
            raise ReceiptNotFound
        if principal is not None:
            await self._access.require(principal, status.project_id, "project.read")
        return IngestReceiptDTO(
            id=status.receipt_id,
            project_id=status.project_id,
            kind="deployment",
            status=status.status,
            reason=None,
            resource_id=None,
            incident_id=None,
            received_at=status.created_at,
            processed_at=None,
        )
