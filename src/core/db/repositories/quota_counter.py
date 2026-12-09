from datetime import date
from uuid import UUID

from sqlalchemy.dialects.postgresql import insert

from src.core.db.models import QuotaCounter
from src.core.db.repositories.base import BaseRepository


class QuotaCounterRepository(BaseRepository[QuotaCounter]):
    model = QuotaCounter

    async def consume(self, project_id: UUID, day: date, limit: int, kind: str = "alerts") -> bool:
        if limit < 1:
            return False
        row = await self.session.scalar(
            insert(QuotaCounter)
            .values(project_id=project_id, day=day, kind=kind, used=1)
            .on_conflict_do_update(
                index_elements=["project_id", "day", "kind"],
                set_={"used": QuotaCounter.used + 1},
                where=QuotaCounter.used < limit,
            )
            .returning(QuotaCounter.used)
        )
        return row is not None
