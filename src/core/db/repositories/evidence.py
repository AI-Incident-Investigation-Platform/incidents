from uuid import UUID

from sqlalchemy import select

from src.core.db.models import Evidence
from src.core.db.repositories.base import BaseRepository


class EvidenceRepository(BaseRepository[Evidence]):
    model = Evidence

    async def get(self, evidence_id: UUID) -> Evidence | None:
        return await self.session.get(Evidence, evidence_id)

    async def for_investigation(
        self, investigation_id: UUID, *, after: UUID | None = None, limit: int = 51
    ) -> list[Evidence]:
        statement = select(Evidence).where(Evidence.investigation_id == investigation_id)
        if after is not None:
            statement = statement.where(Evidence.id > after)
        return list(await self.session.scalars(statement.order_by(Evidence.id).limit(limit)))
