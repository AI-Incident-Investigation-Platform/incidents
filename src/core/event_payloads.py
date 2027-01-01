from uuid import UUID, uuid7

from aiip_kit.messaging.message import MessageV1
from aiip_kit.messaging.topology import Destination, live_investigation
from pydantic import TypeAdapter

from src.core.ai.dto import InvestigationDetailsDTO
from src.core.ai.schemas import ExecutionBudget, InvestigationEventIn
from src.core.db.dto.incident import IncidentDetailsDTO
from src.core.db.models import Incident, Investigation, InvestigationEvent
from src.core.db.repositories.incident import IncidentRepository
from src.core.db.uow import UnitOfWork

_incident_adapter = TypeAdapter(IncidentDetailsDTO)


async def incident_payload(
    repo: IncidentRepository, incident: Incident, service_ids: list[UUID] | None = None
) -> dict:
    return _incident_adapter.dump_python(await repo.details(incident, service_ids), mode="json")


def investigation_details(run: Investigation, environment_id: UUID) -> InvestigationDetailsDTO:
    return InvestigationDetailsDTO(
        id=run.id,
        incident_id=run.incident_id,
        project_id=run.project_id,
        environment_id=environment_id,
        status=run.status,
        created_at=run.created_at,
        started_at=run.started_at,
        finished_at=run.finished_at,
        attempt=run.attempt,
        parent_investigation_id=run.parent_investigation_id,
        current_step=run.current_step,
        tool_calls_count=run.tool_calls_count,
        budget=ExecutionBudget.model_validate(run.budget).to_dto(),
        failure_code=run.failure_code,
        failure_message=run.failure_message,
        cancel_requested=run.cancel_requested_at is not None,
    )


async def publish_local_terminal(uow: UnitOfWork, run: Investigation, finished: MessageV1) -> None:
    """Под блокировкой попытки: ранний terminal AI ещё не опубликован."""
    assert run.finished_at is not None
    row = await uow.events.terminal_event(run.id)
    kind = f"investigation.{run.status}"
    if row is None or row.kind != kind:
        storage_sequence = await uow.events.next_sequence(run.id)
        # Ранний terminal остаётся для дедупликации AI, но его курсор ещё
        # не виден клиенту. Локальный итог замещает его только в публичном потоке.
        public_sequence = (
            row.sequence if row and row.sequence == storage_sequence - 1 else storage_sequence
        )
        event = InvestigationEventIn.model_validate(
            {
                "schema_version": "1.0",
                "event_id": uuid7(),
                "investigation_id": run.id,
                "incident_id": run.incident_id,
                "sequence": public_sequence,
                "type": kind,
                "occurred_at": run.finished_at,
                "data": {},
            }
        )
        row = InvestigationEvent(
            investigation_id=run.id,
            sequence=storage_sequence,
            event_id=event.event_id,
            kind=kind,
            payload=event.model_dump(mode="json"),
            occurred_at=run.finished_at,
        )
        uow.events.add(row)
    await uow.enqueue(
        finished.caused(
            "investigation.event",
            "incidents",
            row.payload,
            aggregate_type="investigation",
            aggregate_id=run.id,
            aggregate_version=row.payload["sequence"],
            actor=finished.actor,
        ),
        Destination.live("incidents", live_investigation(run.project_id, run.id)),
    )
