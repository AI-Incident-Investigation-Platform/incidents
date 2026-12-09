from pydantic import AwareDatetime, BaseModel, Field

from src.api.incident_view import IncidentView
from src.core.projects.context import ContextDeployment, ContextService


class ContextWindow(BaseModel):
    start: AwareDatetime = Field(serialization_alias="from")
    end: AwareDatetime = Field(serialization_alias="to")


class ContextIncident(IncidentView):
    version: int = Field(exclude=True)


class IncidentContext(BaseModel):
    incident: ContextIncident
    services: list[ContextService]
    deployments: list[ContextDeployment]
    window: ContextWindow


class CallbackAck(BaseModel):
    accepted: bool
    deduplicated: bool
