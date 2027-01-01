from datetime import UTC, datetime, timedelta
from typing import Protocol
from uuid import UUID

from aiip_kit.messaging.message import Actor, MessageV1
from aiip_kit.messaging.topology import Destination, live_investigation, live_project

from src.core.ai.dto import (
    CallbackAckDTO,
    ContextWindowDTO,
    IncidentContextDTO,
    InvestigationEventDTO,
    InvestigationResultDTO,
)
from src.core.db.enums import TERMINAL_INVESTIGATION_STATUSES
from src.core.db.models import (
    Evidence,
    Hypothesis,
    Investigation,
    InvestigationEvent,
    InvestigationResult,
    RcaReport,
    TimelineEntry,
)
from src.core.db.repositories.investigation_event import (
    TERMINAL_EVENT_TYPES,
)
from src.core.db.uow import UnitOfWork
from src.core.errors import CallbackConflict, IncidentNotFound, InvestigationNotFound
from src.core.event_payloads import incident_payload
from src.core.projects.context_dto import ContextDeploymentDTO, ContextServiceDTO


class ProjectContextSource(Protocol):
    async def fetch(
        self,
        project_id: UUID,
        environment_id: UUID,
        service_ids: list[UUID],
        start: datetime,
        end: datetime,
    ) -> tuple[list[ContextServiceDTO], list[ContextDeploymentDTO]]: ...


class CallbackService:
    def __init__(
        self,
        uow: UnitOfWork,
        context_source: ProjectContextSource,
    ) -> None:
        self.uow = uow
        self._context_source = context_source

    async def context(self, incident_id: UUID) -> IncidentContextDTO:
        incident = await self.uow.incidents.snapshot(incident_id)
        if incident is None:
            raise IncidentNotFound
        await self.uow.rollback()
        window = ContextWindowDTO(
            start=incident.detected_at - timedelta(minutes=30),
            end=incident.detected_at + timedelta(minutes=5),
        )
        if not incident.service_ids:
            return IncidentContextDTO(incident=incident, services=[], deployments=[], window=window)
        services, deployments = await self._context_source.fetch(
            incident.project_id,
            incident.environment_id,
            incident.service_ids,
            window.start,
            window.end,
        )
        service_ids = set(incident.service_ids)
        return IncidentContextDTO(
            incident=incident,
            window=window,
            services=[
                service
                for service in services
                if service.project_id == incident.project_id
                and service.environment_id == incident.environment_id
                and service.id in service_ids
            ],
            deployments=[
                deployment
                for deployment in deployments
                if deployment.project_id == incident.project_id
                and deployment.environment_id == incident.environment_id
                and deployment.service_id in service_ids
                and window.start <= deployment.deployed_at <= window.end
            ],
        )

    async def _project_id(self, investigation_id: UUID, incident_id: UUID) -> UUID:
        owner = await self.uow.investigations.owner(investigation_id)
        if owner is None:
            raise InvestigationNotFound
        project_id, parent_id = owner
        if parent_id != incident_id:
            raise CallbackConflict("Расследование не относится к инциденту")
        await self.uow.rollback()
        return project_id

    async def event(self, body: InvestigationEventDTO) -> CallbackAckDTO:
        project_id = await self._project_id(body.investigation_id, body.incident_id)
        await self.uow.tombstones.require_active(project_id)
        incident = await self.uow.incidents.get(body.incident_id, lock=True)
        if incident is None:
            raise IncidentNotFound
        run = await self.uow.investigations.get(body.investigation_id, lock=True)
        if run is None:
            raise InvestigationNotFound
        previous = await self.uow.events.event_by_id(body.event_id)
        if previous is not None:
            if (
                previous.investigation_id != body.investigation_id
                or previous.sequence != body.sequence
            ):
                raise CallbackConflict("event_id уже использован")
            response = CallbackAckDTO(accepted=False, deduplicated=True)
            await self.uow.commit()
            return response
        is_finished = run.status in TERMINAL_INVESTIGATION_STATUSES
        if is_finished:
            result = await self.uow.results.get(run.id)
            if result is None or result.payload.get("schema_version") != "1.0":
                response = CallbackAckDTO(accepted=False, deduplicated=True)
                await self.uow.commit()
                return response
            if body.type in TERMINAL_EVENT_TYPES and body.type != f"investigation.{result.status}":
                raise CallbackConflict("Терминальное событие не совпадает с результатом")
        if (
            await self.uow.events.event_by_sequence(body.investigation_id, body.sequence)
            is not None
        ):
            raise CallbackConflict("sequence уже использован")
        is_terminal_event = body.type in TERMINAL_EVENT_TYPES
        terminal = await self.uow.events.terminal_event(run.id)
        if is_terminal_event and terminal is not None:
            raise CallbackConflict("Терминальное событие уже записано")
        if terminal is not None and body.sequence > terminal.sequence:
            raise CallbackConflict("Событие после терминального sequence")
        row = InvestigationEvent(
            investigation_id=body.investigation_id,
            sequence=body.sequence,
            event_id=body.event_id,
            kind=body.type,
            payload=body.payload,
            occurred_at=body.occurred_at,
        )
        if not await self.uow.events.insert_callback(row):
            raise CallbackConflict("event_id уже использован")
        if not is_finished and body.type == "investigation.started":
            run.status = "running"
            run.started_at = body.occurred_at
        if body.type == "tool.started":
            # Progress мог прийти раньше самого события запуска.
            started = await self.uow.events.started_tools(run.id)
            run.tool_calls_count = max(run.tool_calls_count, started)
        if body.tool_calls_count is not None:
            run.tool_calls_count = max(run.tool_calls_count, body.tool_calls_count)
        if body.current_step is not None:
            run.current_step = max(run.current_step, body.current_step)
        if not is_terminal_event or is_finished:
            await self._publish_live_event(run, row)
        response = CallbackAckDTO(accepted=True, deduplicated=False)
        await self.uow.commit()
        return response

    async def _publish_live_event(self, run: Investigation, row: InvestigationEvent) -> None:
        event = MessageV1.event(
            "investigation.event",
            "incidents",
            row.payload,
            project_id=run.project_id,
            lifecycle_version=run.snapshot.get("lifecycle_version"),
            aggregate_type="investigation",
            aggregate_id=run.id,
            aggregate_version=row.sequence,
            actor=Actor(kind="service", id="ai-backend"),
        )
        await self.uow.enqueue(
            event,
            Destination.live("incidents", live_investigation(run.project_id, run.id)),
        )

    async def result(self, body: InvestigationResultDTO) -> CallbackAckDTO:
        project_id = await self._project_id(body.investigation_id, body.incident_id)
        await self.uow.tombstones.require_active(project_id)
        incident = await self.uow.incidents.get(body.incident_id, lock=True)
        if incident is None:
            raise IncidentNotFound
        run = await self.uow.investigations.get(body.investigation_id, lock=True)
        if run is None:
            raise InvestigationNotFound
        if (
            run.status in TERMINAL_INVESTIGATION_STATUSES
            or await self.uow.results.get(run.id) is not None
        ):
            response = CallbackAckDTO(accepted=False, deduplicated=True)
            await self.uow.commit()
            return response
        self.uow.results.add(
            InvestigationResult(
                investigation_id=run.id,
                status=body.status,
                payload=body.payload,
            )
        )
        run.status = body.status
        run.finished_at = body.finished_at
        if body.error:
            run.failure_message = body.error[:1000]
        if body.report is not None:
            self.uow.reports.add(
                RcaReport(
                    investigation_id=run.id,
                    summary=body.report.summary,
                    root_cause=body.report.root_cause,
                    recommendations=body.report.remediation,
                )
            )
        for slot, hypothesis in enumerate(body.hypotheses, start=1):
            self.uow.hypotheses.add(
                Hypothesis(
                    id=hypothesis.id,
                    investigation_id=run.id,
                    slot=slot,
                    title=hypothesis.title,
                    explanation=hypothesis.explanation,
                    status=hypothesis.status,
                    confidence=hypothesis.confidence,
                )
            )
        for evidence in body.evidence:
            self.uow.evidence.add(
                Evidence(
                    id=evidence.id,
                    investigation_id=run.id,
                    hypothesis_id=None,
                    kind=evidence.source_type,
                    title=evidence.title,
                    data=evidence.payload,
                )
            )
        for entry in body.timeline:
            self.uow.timeline.add(
                TimelineEntry(
                    id=entry.id,
                    incident_id=incident.id,
                    investigation_id=run.id,
                    event_type=entry.event_type,
                    title=entry.title,
                    description=entry.description,
                    service_ids=entry.service_ids,
                    source=entry.source,
                    causality=entry.causality,
                    occurred_at=entry.occurred_at,
                )
            )
        incident.status = (
            "awaiting_review" if body.status in {"completed", "inconclusive"} else "open"
        )
        incident.updated_at = datetime.now(UTC)
        incident.version += 1
        self.uow.timeline.add_entry(
            incident.id,
            "investigation.finished",
            "Расследование завершено",
            body.status,
            investigation_id=run.id,
        )
        event = MessageV1.event(
            "investigation.finished",
            "incidents",
            {
                "investigation_id": str(run.id),
                "incident_id": str(incident.id),
                "status": body.status,
                "outcome": body.status if body.status in {"completed", "inconclusive"} else None,
            },
            project_id=run.project_id,
            lifecycle_version=run.snapshot.get("lifecycle_version"),
            aggregate_type="investigation",
            aggregate_id=run.id,
            actor=Actor(kind="service", id="ai-backend"),
        )
        await self.uow.enqueue(event, Destination.event("incidents", "investigation.finished"))
        changed = MessageV1.event(
            "incident.updated",
            "incidents",
            {
                "incident": await incident_payload(self.uow.incidents, incident),
                "changed": ["status"],
            },
            project_id=run.project_id,
            lifecycle_version=run.snapshot.get("lifecycle_version"),
            aggregate_type="incident",
            aggregate_id=incident.id,
            aggregate_version=incident.version,
            actor=Actor(kind="service", id="ai-backend"),
            causation_id=event.message_id,
        )
        await self.uow.enqueue(
            changed,
            Destination.live("incidents", live_project(run.project_id)),
        )
        terminal = await self.uow.events.terminal_event(run.id)
        if terminal is not None and terminal.kind == f"investigation.{body.status}":
            await self._publish_live_event(run, terminal)
        response = CallbackAckDTO(accepted=True, deduplicated=False)
        await self.uow.commit()
        return response
