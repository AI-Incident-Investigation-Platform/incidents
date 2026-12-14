from datetime import datetime
from uuid import UUID

from sqlalchemy import and_, literal, select
from sqlalchemy.orm import load_only

from src.core.db.models import Alert, IngestReceipt, ProjectTombstone
from src.core.db.repositories.base import BaseRepository


class AlertRepository(BaseRepository[Alert]):
    model = Alert

    async def delivery_state(
        self, project_id: UUID, receipt_id: UUID, source: str, source_event_id: str
    ) -> tuple[bool, IngestReceipt | None, Alert | None]:
        # Read in a fresh statement after acquiring the project lock.
        project = select(literal(project_id).label("id")).subquery()
        statement = (
            select(ProjectTombstone.project_id.is_not(None), IngestReceipt, Alert)
            .select_from(project)
            .outerjoin(ProjectTombstone, ProjectTombstone.project_id == project.c.id)
            .outerjoin(IngestReceipt, IngestReceipt.id == receipt_id)
            .outerjoin(
                Alert,
                and_(
                    Alert.project_id == project.c.id,
                    Alert.source == source,
                    Alert.source_event_id == source_event_id,
                ),
            )
            .options(load_only(Alert.id, Alert.payload_hash, Alert.incident_id))
        )
        deleted, receipt, existing = (await self.session.execute(statement)).one()
        return deleted, receipt, existing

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
