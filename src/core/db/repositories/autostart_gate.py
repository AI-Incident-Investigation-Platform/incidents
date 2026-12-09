from uuid import UUID

from src.core.db.models import AutostartGate
from src.core.db.repositories.base import BaseRepository


class AutostartGateRepository(BaseRepository[AutostartGate]):
    model = AutostartGate

    async def get(self, project_id: UUID, incident_id: UUID) -> AutostartGate | None:
        return await self.session.get(AutostartGate, (project_id, incident_id))
