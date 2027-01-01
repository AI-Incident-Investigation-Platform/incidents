from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import load_only

from src.core.db.models import Incident, Investigation, InvestigationResult
from src.core.db.repositories.base import BaseRepository


class InvestigationResultRepository(BaseRepository[InvestigationResult]):
    model = InvestigationResult

    async def get(self, investigation_id: UUID) -> InvestigationResult | None:
        return await self.session.get(InvestigationResult, investigation_id)

    async def report(self, investigation_id: UUID) -> tuple[dict, Incident] | None:
        statement = (
            select(InvestigationResult.payload["report"], Incident)
            .select_from(InvestigationResult)
            .join(Investigation, Investigation.id == InvestigationResult.investigation_id)
            .join(Incident, Incident.id == Investigation.incident_id)
            .options(
                load_only(Incident.project_id, Incident.title, Incident.severity, Incident.status)
            )
            .where(InvestigationResult.investigation_id == investigation_id)
        )
        row = (await self.session.execute(statement)).one_or_none()
        return (row[0], row[1]) if row and isinstance(row[0], dict) else None

    async def hypotheses(self, investigation_id: UUID) -> list[dict]:
        value = await self.session.scalar(
            select(InvestigationResult.payload["hypotheses"]).where(
                InvestigationResult.investigation_id == investigation_id
            )
        )
        return value or []
