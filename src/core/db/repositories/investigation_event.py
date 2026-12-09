from uuid import UUID

from sqlalchemy import func, or_, select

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

    async def event_by_id(self, event_id: UUID) -> InvestigationEvent | None:
        return await self.session.scalar(
            select(InvestigationEvent).where(InvestigationEvent.event_id == event_id)
        )

    async def event_by_sequence(
        self, investigation_id: UUID, sequence: int
    ) -> InvestigationEvent | None:
        return await self.session.get(InvestigationEvent, (investigation_id, sequence))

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
        result_committed = (
            select(InvestigationResult.investigation_id)
            .where(
                InvestigationResult.investigation_id == InvestigationEvent.investigation_id,
                InvestigationResult.payload["schema_version"].astext == "1.0",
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
                    or_(InvestigationEvent.kind.not_in(TERMINAL_EVENT_TYPES), result_committed),
                )
                .order_by(InvestigationEvent.sequence)
                .limit(limit)
            )
        )
