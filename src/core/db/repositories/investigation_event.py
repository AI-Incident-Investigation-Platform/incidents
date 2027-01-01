from uuid import UUID

from sqlalchemy import func, or_, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import load_only

from src.core.db.models import InvestigationEvent, InvestigationResult
from src.core.db.repositories.base import BaseRepository

TERMINAL_EVENT_TYPES = frozenset(
    {
        "investigation.completed",
        "investigation.inconclusive",
        "investigation.failed",
        "investigation.timed_out",
        "investigation.canceled",
    }
)


class InvestigationEventRepository(BaseRepository[InvestigationEvent]):
    model = InvestigationEvent

    async def insert_callback(self, row: InvestigationEvent) -> bool:
        # Блокировка проекта не исключает тот же event_id в другом проекте.
        statement = (
            insert(InvestigationEvent)
            .values(
                investigation_id=row.investigation_id,
                sequence=row.sequence,
                event_id=row.event_id,
                kind=row.kind,
                payload=row.payload,
                occurred_at=row.occurred_at,
            )
            .on_conflict_do_nothing(index_elements=[InvestigationEvent.event_id])
            .returning(InvestigationEvent.event_id)
        )
        return await self.session.scalar(statement) is not None

    async def event_by_id(self, event_id: UUID) -> InvestigationEvent | None:
        return await self.session.scalar(
            select(InvestigationEvent)
            .options(load_only(InvestigationEvent.investigation_id, InvestigationEvent.sequence))
            .where(InvestigationEvent.event_id == event_id)
        )

    async def event_by_sequence(
        self, investigation_id: UUID, sequence: int
    ) -> InvestigationEvent | None:
        return await self.session.get(
            InvestigationEvent,
            (investigation_id, sequence),
            options=[load_only(InvestigationEvent.sequence)],
        )

    async def started_tools(self, investigation_id: UUID) -> int:
        count = await self.session.scalar(
            select(func.count()).where(
                InvestigationEvent.investigation_id == investigation_id,
                InvestigationEvent.kind == "tool.started",
            )
        )
        return count or 0

    async def next_sequence(self, investigation_id: UUID) -> int:
        last = await self.session.scalar(
            select(func.max(InvestigationEvent.sequence)).where(
                InvestigationEvent.investigation_id == investigation_id
            )
        )
        return (last or 0) + 1

    async def terminal_event(self, investigation_id: UUID) -> InvestigationEvent | None:
        return await self.session.scalar(
            select(InvestigationEvent)
            .where(
                InvestigationEvent.investigation_id == investigation_id,
                InvestigationEvent.kind.in_(TERMINAL_EVENT_TYPES),
            )
            .order_by(InvestigationEvent.sequence)
            .limit(1)
        )

    async def events(
        self, investigation_id: UUID, after_sequence: int, limit: int
    ) -> list[InvestigationEvent]:
        if after_sequence >= 2**31 - 1:
            return []
        result_committed = (
            select(InvestigationResult.investigation_id)
            .where(
                InvestigationResult.investigation_id == InvestigationEvent.investigation_id,
                func.concat("investigation.", InvestigationResult.status)
                == InvestigationEvent.kind,
            )
            .exists()
        )
        return list(
            await self.session.scalars(
                select(InvestigationEvent)
                .where(
                    InvestigationEvent.investigation_id == investigation_id,
                    InvestigationEvent.sequence > after_sequence,
                    or_(
                        InvestigationEvent.kind.not_in(TERMINAL_EVENT_TYPES),
                        result_committed
                        & (InvestigationEvent.payload["sequence"].as_integer() > after_sequence),
                    ),
                )
                .order_by(InvestigationEvent.sequence)
                .limit(limit)
            )
        )
