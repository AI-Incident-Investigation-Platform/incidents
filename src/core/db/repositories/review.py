from datetime import datetime
from uuid import UUID

from sqlalchemy import select

from src.core.db.models import Review
from src.core.db.repositories.base import BaseRepository


class ReviewRepository(BaseRepository[Review]):
    model = Review

    async def for_incident(
        self, incident_id: UUID, limit: int, before: tuple[datetime, UUID] | None = None
    ) -> list[Review]:
        statement = select(Review).where(Review.incident_id == incident_id)
        if before is not None:
            statement = statement.where(
                (Review.created_at < before[0])
                | ((Review.created_at == before[0]) & (Review.id < before[1]))
            )
        return list(
            await self.session.scalars(
                statement.order_by(Review.created_at.desc(), Review.id.desc()).limit(limit)
            )
        )
