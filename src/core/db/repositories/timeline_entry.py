from datetime import datetime
from uuid import UUID

from sqlalchemy import select

from src.core.db.dto.timeline_entry import TimelineMilestoneDTO
from src.core.db.enums import TimelineMilestone
from src.core.db.models import TimelineEntry
from src.core.db.repositories.base import BaseRepository


class TimelineEntryRepository(BaseRepository[TimelineEntry]):
    model = TimelineEntry

    def add_entry(
        self,
        incident_id: UUID,
        event_type: str,
        title: str,
        description: str,
        *,
        investigation_id: UUID | None = None,
        service_ids: list[str] | None = None,
    ) -> None:
        self.add(
            TimelineEntry(
                incident_id=incident_id,
                investigation_id=investigation_id,
                event_type=event_type,
                title=title,
                description=description,
                service_ids=service_ids or [],
                source={"source_type": "manual"},
                causality="observed",
            )
        )

    async def for_incident(
        self,
        incident_id: UUID,
        limit: int,
        before: tuple[datetime, UUID] | None = None,
    ) -> list[TimelineEntry]:
        statement = select(TimelineEntry).where(TimelineEntry.incident_id == incident_id)
        if before is not None:
            statement = statement.where(
                (TimelineEntry.occurred_at < before[0])
                | ((TimelineEntry.occurred_at == before[0]) & (TimelineEntry.id < before[1]))
            )
        return list(
            await self.session.scalars(
                statement.order_by(TimelineEntry.occurred_at.desc(), TimelineEntry.id.desc()).limit(
                    limit
                )
            )
        )

    async def milestones(
        self,
        incident_id: UUID,
        limit: int,
        before: tuple[datetime, UUID] | None = None,
    ) -> list[TimelineMilestoneDTO]:
        # Текстовые поля вообще не загружаются в публичную проекцию:
        # AI может прислать даже запись с техническим event_type.
        statement = select(
            TimelineEntry.id,
            TimelineEntry.incident_id,
            TimelineEntry.investigation_id,
            TimelineEntry.event_type,
            TimelineEntry.occurred_at,
        ).where(
            TimelineEntry.incident_id == incident_id,
            TimelineEntry.event_type.in_(tuple(TimelineMilestone)),
        )
        if before is not None:
            statement = statement.where(
                (TimelineEntry.occurred_at < before[0])
                | ((TimelineEntry.occurred_at == before[0]) & (TimelineEntry.id < before[1]))
            )
        rows = await self.session.execute(
            statement.order_by(TimelineEntry.occurred_at.desc(), TimelineEntry.id.desc()).limit(
                limit
            )
        )
        return [
            TimelineMilestoneDTO(
                id=row.id,
                incident_id=row.incident_id,
                investigation_id=row.investigation_id,
                event_type=TimelineMilestone(row.event_type),
                occurred_at=row.occurred_at,
            )
            for row in rows
        ]
