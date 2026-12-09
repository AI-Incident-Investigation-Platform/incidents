from pydantic import TypeAdapter

from src.core.ai.dto import InvestigationDetailsDTO
from src.core.ai.schemas import ExecutionBudget
from src.core.db.dto.incident import IncidentDetailsDTO
from src.core.db.models import Incident, Investigation
from src.core.db.repositories.incident import IncidentRepository

_incident_adapter = TypeAdapter(IncidentDetailsDTO)
_investigation_adapter = TypeAdapter(InvestigationDetailsDTO)


async def incident_payload(repo: IncidentRepository, incident: Incident) -> dict:
    return _incident_adapter.dump_python(await repo.details(incident), mode="json")


def investigation_details(run: Investigation, incident: Incident) -> InvestigationDetailsDTO:
    return InvestigationDetailsDTO(
        id=run.id,
        incident_id=run.incident_id,
        project_id=run.project_id,
        environment_id=incident.environment_id,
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


def investigation_payload(run: Investigation, incident: Incident) -> dict:
    return _investigation_adapter.dump_python(investigation_details(run, incident), mode="json")
