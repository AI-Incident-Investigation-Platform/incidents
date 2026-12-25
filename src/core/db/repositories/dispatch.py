from copy import deepcopy
from datetime import UTC, datetime, timedelta
from uuid import uuid7

from sqlalchemy import Select, case, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from src.core.db.dto.dispatch import CancelClaim, DispatchClaim, ResultClaim
from src.core.db.models import Incident, Investigation, InvestigationResult, ProjectTombstone
from src.core.db.repositories.project_tombstone import ProjectTombstoneRepository
from src.core.db.repositories.timeline_entry import TimelineEntryRepository


class DispatchRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def next_delay(self) -> float | None:
        """Ближайшее действие, включая восстановление после потери владельца lease."""
        run = Investigation
        now = datetime.now(UTC)
        # Для неотправленного Start deadline действует даже при занятом lease.
        expires = case(
            (run.admission_state == "not_sent", run.deadline),
            (run.deadline.is_not(None), func.greatest(run.deadline, run.lease_until)),
        )
        can_start = (
            (run.status == "pending")
            & run.admission_state.in_(("unknown", "not_sent"))
            & run.cancel_requested_at.is_(None)
        )
        can_cancel = (
            run.admission_state.in_(("unknown", "admitted"))
            & run.cancel_requested_at.is_not(None)
            & run.cancel_delivered_at.is_(None)
        )
        can_read = ((run.admission_state == "admitted") | (run.status == "running")) & (
            run.cancel_requested_at.is_(None) | run.cancel_delivered_at.is_not(None)
        )
        action = case(
            (
                can_start | can_cancel | can_read,
                func.greatest(now, run.next_start_at, run.lease_until),
            )
        )
        due = await self.session.scalar(
            select(func.min(func.least(expires, action))).where(
                run.status.in_(("pending", "running")),
                run.project_id.not_in(select(ProjectTombstone.project_id)),
            )
        )
        return None if due is None else max(0.0, (due - datetime.now(UTC)).total_seconds())

    async def claim_timeout(self) -> tuple[Investigation, Incident] | None:
        now = datetime.now(UTC)
        candidate = (
            await self.session.execute(
                select(Investigation.id, Investigation.incident_id, Investigation.project_id)
                .where(
                    Investigation.project_id.not_in(select(ProjectTombstone.project_id)),
                    Investigation.status.in_(("pending", "running")),
                    Investigation.admission_state == "not_sent",
                    Investigation.deadline.is_not(None),
                    Investigation.deadline <= now,
                )
                .order_by(Investigation.deadline)
                .limit(1)
            )
        ).one_or_none()
        if candidate is None:
            return None
        if not await ProjectTombstoneRepository(self.session).active_locked(candidate.project_id):
            return None
        incident = await self.session.get(
            Incident, candidate.incident_id, with_for_update=True, populate_existing=True
        )
        run = await self.session.get(
            Investigation, candidate.id, with_for_update=True, populate_existing=True
        )
        if (
            incident is None
            or run is None
            or run.status not in {"pending", "running"}
            or run.admission_state != "not_sent"
            or run.deadline is None
            or run.deadline > now
        ):
            return None
        await self._timeout(run, incident, now)
        return run, incident

    async def claim_result(self) -> ResultClaim | None:
        now = datetime.now(UTC)
        run = await self._claim_active(
            select(Investigation)
            .where(
                Investigation.project_id.not_in(select(ProjectTombstone.project_id)),
                Investigation.status.in_(("pending", "running")),
                or_(Investigation.lease_until.is_(None), Investigation.lease_until < now),
                or_(
                    (
                        Investigation.admission_state.in_(("admitted", "unknown"))
                        & (Investigation.deadline <= now)
                    ),
                    (
                        or_(
                            Investigation.admission_state == "admitted",
                            Investigation.status == "running",
                        )
                        & or_(
                            Investigation.next_start_at.is_(None),
                            Investigation.next_start_at <= now,
                        )
                        & or_(
                            Investigation.cancel_requested_at.is_(None),
                            Investigation.cancel_delivered_at.is_not(None),
                        )
                    ),
                ),
            )
            .order_by(Investigation.deadline, Investigation.created_at)
            .limit(1)
        )
        if run is None:
            return None
        token = uuid7()
        run.lease_token = token
        run.lease_until = now + timedelta(seconds=30)
        return ResultClaim(run.id, run.incident_id, token)

    async def finish_result_check(
        self, claim: ResultClaim
    ) -> tuple[Investigation, Incident] | None:
        current = await self.session.get(Investigation, claim.investigation_id)
        if current is None or not await ProjectTombstoneRepository(self.session).active_locked(
            current.project_id
        ):
            return None
        incident = await self.session.get(
            Incident, claim.incident_id, with_for_update=True, populate_existing=True
        )
        run = await self.session.get(
            Investigation, claim.investigation_id, with_for_update=True, populate_existing=True
        )
        if run is None or run.lease_token != claim.lease_token:
            return None
        run.lease_until = None
        run.lease_token = None
        if incident is None or run.status not in {"pending", "running"}:
            return None
        now = datetime.now(UTC)
        if run.deadline is not None and run.deadline <= now:
            await self._timeout(run, incident, now)
            return run, incident
        if run.cancel_requested_at is None or run.cancel_delivered_at is not None:
            run.next_start_at = now + timedelta(seconds=5)
        return None

    async def _timeout(self, run: Investigation, incident: Incident, now: datetime) -> None:
        run.status = "timed_out"
        run.finished_at = now
        run.lease_token = None
        run.lease_until = None
        run.next_start_at = None
        run.failure_code = "deadline_exceeded"
        run.failure_message = "Истекло время расследования"
        self.session.add(
            InvestigationResult(
                investigation_id=run.id,
                status="timed_out",
                payload={"status": "timed_out", "reason": "deadline_exceeded"},
            )
        )
        incident.status = "open"
        incident.updated_at = now
        incident.version += 1
        TimelineEntryRepository(self.session).add_entry(
            incident.id,
            "investigation.finished",
            "Расследование завершено",
            "timed_out",
            investigation_id=run.id,
        )

    async def claim_start(self) -> DispatchClaim | None:
        now = datetime.now(UTC)
        run = await self._claim_active(
            select(Investigation)
            .where(
                Investigation.project_id.not_in(select(ProjectTombstone.project_id)),
                Investigation.status == "pending",
                Investigation.admission_state.in_(("not_sent", "unknown")),
                or_(Investigation.deadline.is_(None), Investigation.deadline > now),
                or_(Investigation.next_start_at.is_(None), Investigation.next_start_at <= now),
                or_(Investigation.lease_until.is_(None), Investigation.lease_until < now),
                Investigation.cancel_requested_at.is_(None),
            )
            .order_by(Investigation.created_at)
            .limit(1)
        )
        if run is None:
            return None
        request = run.snapshot.get("start_request")
        if not isinstance(request, dict) or request.get("investigation_id") != str(run.id):
            raise ValueError("У расследования нет согласованного снимка Start")
        token = uuid7()
        admission_state = run.admission_state
        run.admission_state = "unknown"
        run.lease_token = token
        run.lease_until = now + timedelta(seconds=30)
        return DispatchClaim(run.id, token, admission_state, deepcopy(request))

    async def apply_start(
        self,
        claim: DispatchClaim,
        *,
        state: str,
        status: str | None = None,
        retry_after: int = 5,
    ) -> bool:
        current = await self.session.get(Investigation, claim.investigation_id)
        if current is None or not await ProjectTombstoneRepository(self.session).active_locked(
            current.project_id
        ):
            return False
        run = await self.session.get(
            Investigation, claim.investigation_id, with_for_update=True, populate_existing=True
        )
        if (
            run is None
            or run.lease_token != claim.lease_token
            or run.status not in {"pending", "running"}
        ):
            return False
        now = datetime.now(UTC)
        if state == "not_sent" and run.cancel_requested_at is not None:
            state = "unknown"
        run.admission_state = state
        run.lease_token = None
        run.lease_until = None
        run.next_start_at = None if state == "admitted" else now + timedelta(seconds=retry_after)
        if status == "running" and run.status == "pending":
            run.status = "running"
            run.started_at = now
        return True

    async def claim_cancel(self) -> CancelClaim | None:
        now = datetime.now(UTC)
        run = await self._claim_active(
            select(Investigation)
            .where(
                Investigation.project_id.not_in(select(ProjectTombstone.project_id)),
                Investigation.status.in_(("pending", "running")),
                Investigation.admission_state.in_(("admitted", "unknown")),
                or_(Investigation.deadline.is_(None), Investigation.deadline > now),
                Investigation.cancel_requested_at.is_not(None),
                Investigation.cancel_delivered_at.is_(None),
                or_(Investigation.next_start_at.is_(None), Investigation.next_start_at <= now),
                or_(Investigation.lease_until.is_(None), Investigation.lease_until < now),
            )
            .order_by(Investigation.cancel_requested_at)
            .limit(1)
        )
        if run is None:
            return None
        token = uuid7()
        run.lease_token = token
        run.lease_until = now + timedelta(seconds=30)
        return CancelClaim(run.id, token, run.admission_state)

    async def apply_cancel(
        self, claim: CancelClaim, delivered: bool, *, not_found: bool = False
    ) -> tuple[Investigation, Incident] | None:
        current = await self.session.get(Investigation, claim.investigation_id)
        if current is None:
            return None
        if not await ProjectTombstoneRepository(self.session).active_locked(current.project_id):
            return None
        incident = await self.session.get(
            Incident, current.incident_id, with_for_update=True, populate_existing=True
        )
        run = await self.session.get(
            Investigation, claim.investigation_id, with_for_update=True, populate_existing=True
        )
        if run is None or run.lease_token != claim.lease_token:
            return None
        run.lease_token = None
        run.lease_until = None
        now = datetime.now(UTC)
        closed_now = False
        if (
            not_found
            and run.deadline is not None
            and now >= run.deadline
            and run.status in {"pending", "running"}
        ):
            assert incident is not None
            await self._timeout(run, incident, now)
            closed_now = True
        if delivered:
            run.admission_state = "admitted"
            run.cancel_delivered_at = now
            run.next_start_at = None
        elif run.status in {"pending", "running"}:
            run.next_start_at = now + timedelta(seconds=5)
        if closed_now and incident is not None:
            return run, incident
        return None

    async def _claim_active(self, statement: Select[tuple[Investigation]]) -> Investigation | None:
        candidate = await self.session.scalar(statement)
        if candidate is None:
            return None
        if not await ProjectTombstoneRepository(self.session).active_locked(candidate.project_id):
            return None
        # Проект блокируется раньше строки. После ожидания условия lease/status
        # и ORM-состояние перечитываются, а не берутся из первого SELECT.
        return await self.session.scalar(
            statement.where(Investigation.id == candidate.id)
            .with_for_update(skip_locked=True)
            .execution_options(populate_existing=True)
        )
