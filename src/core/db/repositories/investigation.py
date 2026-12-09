from datetime import datetime
from uuid import UUID

from sqlalchemy import select

from src.core.db.models import Investigation
from src.core.db.repositories.base import BaseRepository


class InvestigationRepository(BaseRepository[Investigation]):
    model = Investigation

    async def get(self, investigation_id: UUID, *, lock: bool = False) -> Investigation | None:
        statement = select(Investigation).where(Investigation.id == investigation_id)
        if lock:
            statement = statement.with_for_update().execution_options(populate_existing=True)
        return await self.session.scalar(statement)

    async def history(self, incident_id: UUID) -> list[Investigation]:
        return list(
            await self.session.scalars(
                select(Investigation)
                .where(Investigation.incident_id == incident_id)
                .order_by(Investigation.attempt.desc())
            )
        )

    async def list_for_project(
        self,
        project_id: UUID,
        *,
        limit: int,
        status: str | None = None,
        before: tuple[datetime, UUID] | None = None,
    ) -> list[Investigation]:
        statement = select(Investigation).where(Investigation.project_id == project_id)
        if status is not None:
            statement = statement.where(Investigation.status == status)
        if before is not None:
            statement = statement.where(
                (Investigation.created_at < before[0])
                | ((Investigation.created_at == before[0]) & (Investigation.id < before[1]))
            )
        return list(
            await self.session.scalars(
                statement.order_by(Investigation.created_at.desc(), Investigation.id.desc()).limit(
                    limit
                )
            )
        )
