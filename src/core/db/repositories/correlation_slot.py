from uuid import UUID

from sqlalchemy import select

from src.core.db.models import CorrelationSlot
from src.core.db.repositories.base import BaseRepository


class CorrelationSlotRepository(BaseRepository[CorrelationSlot]):
    model = CorrelationSlot

    async def get(self, project_id: UUID, key: str) -> CorrelationSlot | None:
        return await self.session.scalar(
            select(CorrelationSlot)
            .where(CorrelationSlot.project_id == project_id, CorrelationSlot.correlation_key == key)
            .with_for_update()
        )
