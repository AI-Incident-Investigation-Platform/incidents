import base64
import binascii
import json
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid7

from aiip_kit.access.checker import AccessChecker
from aiip_kit.access.model import Principal, ProjectGrant
from aiip_kit.messaging.message import Actor, MessageV1
from aiip_kit.messaging.topology import Destination, live_project

from src.api.idempotency import request_hash as _request_hash
from src.api.investigations.dto import CancelAckDTO, InvestigationsPageDTO
from src.api.investigations.rules import next_attempt, retry_allowed
from src.core.ai.dto import InvestigationDetailsDTO, StartRequestDTO
from src.core.ai.schemas import ExecutionBudget
from src.core.db.models import Incident, Investigation
from src.core.db.uow import UnitOfWork
from src.core.errors import (
    IdempotencyConflict,
    IncidentNotFound,
    InvalidRequestError,
    InvestigationConflict,
    InvestigationNotFound,
)
from src.core.event_payloads import incident_payload, investigation_details, investigation_payload


class InvestigationService:
    def __init__(self, uow: UnitOfWork, access: AccessChecker) -> None:
        self.uow = uow
        self._access = access

    async def _incident_project(self, incident_id: UUID) -> UUID:
        incident = await self.uow.incidents.get(incident_id)
        if incident is None:
            raise IncidentNotFound
        project_id = incident.project_id
        await self.uow.rollback()
        return project_id

    async def _investigation_project(self, investigation_id: UUID) -> UUID:
        run = await self.uow.investigations.get(investigation_id)
        if run is None:
            raise InvestigationNotFound
        project_id = run.project_id
        await self.uow.rollback()
        return project_id

    async def _event(
        self,
        run: Investigation,
        incident: Incident,
        grant: ProjectGrant,
        actor_id: UUID,
    ) -> None:
        message = MessageV1.event(
            "investigation.created",
            "incidents",
            {"investigation": investigation_payload(run, incident)},
            aggregate_type="investigation",
            aggregate_id=run.id,
            aggregate_version=1,
            project_id=run.project_id,
            lifecycle_version=grant.lifecycle_version,
            actor=Actor(kind="user", id=str(actor_id)),
        )
        await self.uow.enqueue(message, Destination.event("incidents", "investigation.created"))
        await self._publish_incident_updated(incident, grant, actor_id, message.message_id)

    async def _publish_incident_updated(
        self,
        incident: Incident,
        grant: ProjectGrant,
        actor_id: UUID,
        causation_id: UUID,
    ) -> None:
        changed = MessageV1.event(
            "incident.updated",
            "incidents",
            {
                "incident": await incident_payload(self.uow.incidents, incident),
                "changed": ["status"],
            },
            aggregate_type="incident",
            aggregate_id=incident.id,
            aggregate_version=incident.version,
            project_id=incident.project_id,
            lifecycle_version=grant.lifecycle_version,
            actor=Actor(kind="user", id=str(actor_id)),
            causation_id=causation_id,
        )
        await self.uow.enqueue(changed, Destination.event("incidents", "incident.updated"))
        await self.uow.enqueue(
            changed.model_copy(update={"message_id": uuid7(), "causation_id": changed.message_id}),
            Destination.live("incidents", live_project(incident.project_id)),
        )

    async def _create_locked(
        self,
        incident: Incident,
        grant: ProjectGrant,
        actor_id: UUID,
        *,
        context_note: str | None,
        parent_id: UUID | None,
    ) -> Investigation:
        history = await self.uow.investigations.history(incident.id)
        attempt = next_attempt([(item.status, item.attempt) for item in history])
        budget = ExecutionBudget()
        now = datetime.now(UTC)
        run = Investigation(
            incident_id=incident.id,
            project_id=incident.project_id,
            attempt=attempt,
            status="pending",
            snapshot={
                "incident_id": str(incident.id),
                "version": incident.version,
                "title": incident.title,
                "severity": incident.severity,
                "lifecycle_version": grant.lifecycle_version,
            },
            budget=budget.model_dump(),
            context_note=context_note,
            admission_state="not_sent",
            created_at=now,
            deadline=now + timedelta(seconds=budget.timeout_seconds),
            parent_investigation_id=parent_id,
            current_step=0,
            tool_calls_count=0,
        )
        self.uow.investigations.add(run)
        await self.uow.flush()
        services = await self.uow.incidents.services(incident.id)
        run.snapshot = {
            **run.snapshot,
            "start_request": StartRequestDTO(
                investigation_id=run.id,
                incident_id=incident.id,
                project_id=incident.project_id,
                environment_id=incident.environment_id,
                service_ids=tuple(item.service_id for item in services),
                detected_at=incident.detected_at,
                alert_summary=incident.title,
                budget=budget.to_dto(),
                attempt=run.attempt,
                parent_investigation_id=parent_id,
            ).to_payload(),
        }
        incident.status = "investigating"
        incident.updated_at = now
        incident.version += 1
        self.uow.timeline.add_entry(
            incident.id,
            "investigation.created",
            "Расследование запущено",
            f"Попытка {attempt}",
            investigation_id=run.id,
        )
        await self._event(run, incident, grant, actor_id)
        return run

    async def start(
        self, principal: Principal, incident_id: UUID, context_note: str | None, key: str
    ) -> InvestigationDetailsDTO:
        grant = await self._access.require(
            principal, await self._incident_project(incident_id), "investigation.run"
        )
        if not key or len(key) > 200:
            raise InvalidRequestError("Нужен Idempotency-Key длиной до 200 символов")
        digest = _request_hash(incident_id, {"context_note": context_note})
        await self.uow.tombstones.require_active(grant.project_id)
        row, fresh = await self.uow.idempotency_keys.reserve(
            grant.project_id, principal.user_id, "start", key, digest
        )
        if row.request_hash != digest:
            raise IdempotencyConflict
        if not fresh:
            if row.response is None:
                raise InvestigationConflict("Незавершённый повтор запроса")
            existing = await self.uow.investigations.get(UUID(row.response["investigation_id"]))
            assert existing is not None
            incident = await self.uow.incidents.get(incident_id)
            assert incident is not None
            response = investigation_details(existing, incident)
            await self.uow.commit()
            return response
        incident = await self.uow.incidents.get(incident_id, lock=True)
        if incident is None:
            raise IncidentNotFound
        if incident.status == "resolved":
            raise InvestigationConflict("Закрытый инцидент нужно сначала открыть")
        run = await self._create_locked(
            incident,
            grant,
            principal.user_id,
            context_note=context_note,
            parent_id=None,
        )
        row.response = {"investigation_id": str(run.id)}
        await self.uow.flush()
        response = investigation_details(run, incident)
        await self.uow.commit()
        return response

    async def get(self, principal: Principal, investigation_id: UUID) -> InvestigationDetailsDTO:
        project_id = await self._investigation_project(investigation_id)
        await self._access.require(principal, project_id, "project.read")
        run = await self.uow.investigations.get(investigation_id)
        if run is None:
            raise InvestigationNotFound
        incident = await self.uow.incidents.get(run.incident_id)
        assert incident is not None
        return investigation_details(run, incident)

    async def list_for_incident(
        self, principal: Principal, incident_id: UUID
    ) -> InvestigationsPageDTO:
        await self._access.require(
            principal, await self._incident_project(incident_id), "project.read"
        )
        incident = await self.uow.incidents.get(incident_id)
        assert incident is not None
        runs = await self.uow.investigations.history(incident_id)
        return InvestigationsPageDTO(items=[investigation_details(run, incident) for run in runs])

    async def list_for_project(
        self,
        principal: Principal,
        project_id: UUID,
        *,
        status: str | None = None,
        cursor: str | None = None,
        limit: int = 50,
    ) -> InvestigationsPageDTO:
        await self._access.require(principal, project_id, "project.read")
        before = None
        if cursor is not None:
            try:
                value = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4))
                timestamp, run_id = json.loads(value)
                before = (datetime.fromisoformat(timestamp), UUID(run_id))
            except (ValueError, TypeError, UnicodeDecodeError, binascii.Error) as exc:
                raise InvalidRequestError("Неверный cursor") from exc
        runs = await self.uow.investigations.list_for_project(
            project_id, limit=limit + 1, status=status, before=before
        )
        has_more = len(runs) > limit
        runs = runs[:limit]
        incidents = {run.incident_id: await self.uow.incidents.get(run.incident_id) for run in runs}
        items = []
        for run in runs:
            incident = incidents[run.incident_id]
            assert incident is not None
            items.append(investigation_details(run, incident))
        next_cursor = None
        if has_more and runs:
            data = json.dumps([runs[-1].created_at.isoformat(), str(runs[-1].id)])
            next_cursor = base64.urlsafe_b64encode(data.encode()).decode().rstrip("=")
        return InvestigationsPageDTO(items=items, next_cursor=next_cursor)

    async def cancel(self, principal: Principal, investigation_id: UUID) -> CancelAckDTO:
        project_id = await self._investigation_project(investigation_id)
        grant = await self._access.require(principal, project_id, "investigation.run")
        run = await self.uow.investigations.get(investigation_id)
        if run is None:
            raise InvestigationNotFound
        await self.uow.tombstones.require_active(project_id)
        incident = await self.uow.incidents.get(run.incident_id, lock=True)
        assert incident is not None
        run = await self.uow.investigations.get(investigation_id, lock=True)
        assert run is not None
        if run.status in {"pending", "running"} and run.cancel_requested_at is None:
            now = datetime.now(UTC)
            run.cancel_requested_at = now
            run.next_start_at = None
            if run.status == "pending" and run.admission_state == "not_sent":
                run.status = "canceled"
                run.finished_at = now
                incident.status = "open"
                incident.updated_at = now
                incident.version += 1
                self.uow.timeline.add_entry(
                    incident.id,
                    "investigation.finished",
                    "Расследование завершено",
                    "canceled",
                    investigation_id=run.id,
                )
                finished = MessageV1.event(
                    "investigation.finished",
                    "incidents",
                    {
                        "investigation_id": str(run.id),
                        "incident_id": str(incident.id),
                        "status": "canceled",
                        "outcome": None,
                    },
                    project_id=run.project_id,
                    lifecycle_version=grant.lifecycle_version,
                    aggregate_type="investigation",
                    aggregate_id=run.id,
                    actor=Actor(kind="user", id=str(principal.user_id)),
                )
                await self.uow.enqueue(
                    finished,
                    Destination.event("incidents", "investigation.finished"),
                )
                await self._publish_incident_updated(
                    incident, grant, principal.user_id, finished.message_id
                )
            await self.uow.flush()
        response = CancelAckDTO(investigation_id=run.id, status=run.status)
        await self.uow.commit()
        return response

    async def retry(
        self, principal: Principal, investigation_id: UUID, key: str
    ) -> InvestigationDetailsDTO:
        project_id = await self._investigation_project(investigation_id)
        grant = await self._access.require(principal, project_id, "investigation.run")
        if not key or len(key) > 200:
            raise InvalidRequestError("Нужен Idempotency-Key длиной до 200 символов")
        digest = _request_hash(investigation_id)
        parent = await self.uow.investigations.get(investigation_id)
        if parent is None:
            raise InvestigationNotFound
        await self.uow.tombstones.require_active(project_id)
        row, fresh = await self.uow.idempotency_keys.reserve(
            project_id, principal.user_id, "retry", key, digest
        )
        if row.request_hash != digest:
            raise IdempotencyConflict
        incident = await self.uow.incidents.get(parent.incident_id, lock=True)
        assert incident is not None
        if not fresh:
            if row.response is None:
                raise InvestigationConflict("Незавершённый повтор запроса")
            existing = await self.uow.investigations.get(UUID(row.response["investigation_id"]))
            assert existing is not None
            response = investigation_details(existing, incident)
            await self.uow.commit()
            return response
        parent = await self.uow.investigations.get(investigation_id, lock=True)
        if parent is None:
            raise InvestigationNotFound
        if not retry_allowed(parent.status):
            raise InvestigationConflict("Повтор возможен после завершения попытки")
        if incident.status == "resolved":
            raise InvestigationConflict("Закрытый инцидент нужно сначала открыть")
        run = await self._create_locked(
            incident,
            grant,
            principal.user_id,
            context_note=parent.context_note,
            parent_id=parent.id,
        )
        row.response = {"investigation_id": str(run.id)}
        await self.uow.flush()
        response = investigation_details(run, incident)
        await self.uow.commit()
        return response
