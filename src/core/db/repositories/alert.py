from datetime import datetime
from uuid import UUID

from sqlalchemy import select

from src.core.db.models import Alert
from src.core.db.repositories.base import BaseRepository


class AlertRepository(BaseRepository[Alert]):
    model = Alert

    async def alert(self, project_id: UUID, source: str, source_event_id: str) -> Alert | None:
        return await self.session.scalar(
            select(Alert).where(
                Alert.project_id == project_id,
                Alert.source == source,
                Alert.source_event_id == source_event_id,
            )
        )

    async def incident_alerts(
        self,
        incident_id: UUID,
        limit: int,
        before: tuple[datetime, UUID] | None = None,
    ) -> list[Alert]:
        statement = select(Alert).where(Alert.incident_id == incident_id)
        if before is not None:
            statement = statement.where(
                (Alert.received_at < before[0])
                | ((Alert.received_at == before[0]) & (Alert.id < before[1]))
            )
        return list(
            await self.session.scalars(
                statement.order_by(Alert.received_at.desc(), Alert.id.desc()).limit(limit)
            )
        )
