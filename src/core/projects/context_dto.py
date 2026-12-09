from dataclasses import dataclass
from datetime import datetime
from uuid import UUID


@dataclass(frozen=True)
class ContextServiceDTO:
    id: UUID
    project_id: UUID
    environment_id: UUID
    name: str
    external_names: list[str]
    created_at: datetime


@dataclass(frozen=True)
class ContextDeploymentDTO:
    id: UUID
    project_id: UUID
    environment_id: UUID
    service_id: UUID
    version: str
    deployed_at: datetime
    status: str
    source: str
