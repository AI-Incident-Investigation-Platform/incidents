from uuid import UUID

from src.core.db.models import RcaReport
from src.core.db.repositories.base import BaseRepository


class RcaReportRepository(BaseRepository[RcaReport]):
    model = RcaReport

    async def get(self, investigation_id: UUID) -> RcaReport | None:
        return await self.session.get(RcaReport, investigation_id)
