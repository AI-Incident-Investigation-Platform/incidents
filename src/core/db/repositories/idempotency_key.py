from datetime import UTC, datetime, timedelta
from uuid import UUID

from sqlalchemy.dialects.postgresql import insert

from src.core.db.models import IdempotencyKey
from src.core.db.repositories.base import BaseRepository


class IdempotencyKeyRepository(BaseRepository[IdempotencyKey]):
    model = IdempotencyKey

    async def reserve(
        self, project_id: UUID, actor_id: UUID, operation: str, key: str, request_hash: str
    ) -> tuple[IdempotencyKey, bool]:
        values = {
            "project_id": project_id,
            "actor_id": actor_id,
            "operation": operation,
            "key": key,
            "request_hash": request_hash,
            "expires_at": datetime.now(UTC) + timedelta(hours=24),
        }
        inserted = await self.session.scalar(
            insert(IdempotencyKey)
            .values(**values)
            .on_conflict_do_nothing()
            .returning(IdempotencyKey.key)
        )
        row = await self.session.get(IdempotencyKey, (project_id, actor_id, operation, key))
        assert row is not None
        return row, inserted is not None
