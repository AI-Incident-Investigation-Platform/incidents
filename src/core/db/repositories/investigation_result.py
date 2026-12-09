from uuid import UUID

from src.core.db.models import InvestigationResult
from src.core.db.repositories.base import BaseRepository


class InvestigationResultRepository(BaseRepository[InvestigationResult]):
    model = InvestigationResult

    async def get(self, investigation_id: UUID) -> InvestigationResult | None:
        return await self.session.get(InvestigationResult, investigation_id)
