from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy.dialects.postgresql import insert

from src.core.db.models import IdempotencyKey
from src.core.db.repositories.base import BaseRepository


class IdempotencyKeyRepository(BaseRepository[IdempotencyKey]):
    model = IdempotencyKey

    async def find(
        self, project_id: UUID, actor_id: UUID, operation: str, key: str
    ) -> IdempotencyKey | None:
        return await self.session.get(IdempotencyKey, (project_id, actor_id, operation, key))

    async def reserve(
        self, project_id: UUID, actor_id: UUID, operation: str, key: str, request_hash: str
    ) -> tuple[IdempotencyKey, bool]:
        values = {
            "project_id": project_id,
            "actor_id": actor_id,
            "operation": operation,
            "key": key,
            "request_hash": request_hash,
            # Обязательная колонка старой схемы. Ключ удаляет только cleanup проекта.
            "expires_at": datetime.max.replace(tzinfo=UTC),
        }
        inserted = await self.session.scalar(
            insert(IdempotencyKey)
            .values(**values)
            .on_conflict_do_nothing()
            .returning(IdempotencyKey.key)
        )
        row = await self.find(project_id, actor_id, operation, key)
        assert row is not None
        return row, inserted is not None
