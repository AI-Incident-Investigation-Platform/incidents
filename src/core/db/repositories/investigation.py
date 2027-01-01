from datetime import datetime
from uuid import UUID

from sqlalchemy import Select, func, select, tuple_
from sqlalchemy.orm import defer, load_only

from src.core.db.models import Incident, Investigation
from src.core.db.repositories.base import BaseRepository


class InvestigationRepository(BaseRepository[Investigation]):
    model = Investigation

    async def attempts(self, incident_id: UUID) -> tuple[int, bool]:
        latest = select(func.max(Investigation.attempt)).where(
            Investigation.incident_id == incident_id
        )
        active = select(Investigation.id).where(
            Investigation.incident_id == incident_id,
            Investigation.status.in_(("pending", "running")),
        )
        row = (await self.session.execute(select(latest.scalar_subquery(), active.exists()))).one()
        return row[0] or 0, row[1]

    async def project_id(self, investigation_id: UUID) -> UUID | None:
        return await self.session.scalar(
            select(Investigation.project_id).where(Investigation.id == investigation_id)
        )

    async def incident_id(self, investigation_id: UUID) -> UUID | None:
        return await self.session.scalar(
            select(Investigation.incident_id).where(Investigation.id == investigation_id)
        )

    async def status_for_incident(self, incident_id: UUID, investigation_id: UUID) -> str | None:
        return await self.session.scalar(
            select(Investigation.status).where(
                Investigation.id == investigation_id, Investigation.incident_id == incident_id
            )
        )

    async def lock_for_cancel(self, investigation_id: UUID) -> Investigation | None:
        return await self.session.scalar(
            select(Investigation)
            .where(Investigation.id == investigation_id)
            .options(
                load_only(
                    Investigation.incident_id,
                    Investigation.project_id,
                    Investigation.status,
                    Investigation.cancel_requested_at,
                    Investigation.admission_state,
                    raiseload=True,
                )
            )
            .with_for_update()
            .execution_options(populate_existing=True)
        )

    async def lock_for_retry(self, investigation_id: UUID) -> Investigation | None:
        return await self.session.scalar(
            select(Investigation)
            .where(Investigation.id == investigation_id)
            .options(load_only(Investigation.status, Investigation.context_note, raiseload=True))
            .with_for_update()
            .execution_options(populate_existing=True)
        )

    async def owner(self, investigation_id: UUID) -> tuple[UUID, UUID] | None:
        statement = select(Investigation.project_id, Investigation.incident_id).where(
            Investigation.id == investigation_id
        )
        row = (await self.session.execute(statement)).one_or_none()
        return (row[0], row[1]) if row else None

    @staticmethod
    def _details() -> Select[tuple[Investigation, UUID]]:
        return (
            select(Investigation, Incident.environment_id)
            .join(Incident, Incident.id == Investigation.incident_id)
            .options(defer(Investigation.snapshot), defer(Investigation.context_note))
        )

    async def details(self, investigation_id: UUID) -> tuple[Investigation, UUID] | None:
        row = (
            await self.session.execute(self._details().where(Investigation.id == investigation_id))
        ).one_or_none()
        return (row[0], row[1]) if row else None

    async def get(self, investigation_id: UUID, *, lock: bool = False) -> Investigation | None:
        statement = select(Investigation).where(Investigation.id == investigation_id)
        if lock:
            statement = statement.with_for_update().execution_options(populate_existing=True)
        return await self.session.scalar(statement)

    @staticmethod
    def _summary() -> Select[tuple[Investigation]]:
        return select(Investigation).options(
            defer(Investigation.snapshot, raiseload=True),
            defer(Investigation.context_note, raiseload=True),
            defer(Investigation.admission_state, raiseload=True),
            defer(Investigation.lease_token, raiseload=True),
            defer(Investigation.lease_until, raiseload=True),
            defer(Investigation.next_start_at, raiseload=True),
            defer(Investigation.deadline, raiseload=True),
            defer(Investigation.cancel_delivered_at, raiseload=True),
        )

    async def summary(self, investigation_id: UUID) -> Investigation | None:
        return await self.session.scalar(
            self._summary().where(Investigation.id == investigation_id)
        )

    async def history(self, incident_id: UUID) -> list[Investigation]:
        return list(
            await self.session.scalars(
                self._summary()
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
    ) -> list[tuple[Investigation, UUID]]:
        statement = self._details().where(Investigation.project_id == project_id)
        if status is not None:
            statement = statement.where(Investigation.status == status)
        if before is not None:
            statement = statement.where(tuple_(Investigation.created_at, Investigation.id) < before)
        rows = await self.session.execute(
            statement.order_by(Investigation.created_at.desc(), Investigation.id.desc()).limit(
                limit
            )
        )
        return [(run, environment_id) for run, environment_id in rows]
