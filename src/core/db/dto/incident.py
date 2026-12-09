from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from src.core.db.dto.base import BaseDTO


@dataclass(frozen=True)
class IncidentDTO(BaseDTO):
    id: UUID
    title: str
    description: str | None
    project_id: UUID
    environment_id: UUID
    severity: str
    status: str
    source: str
    detected_at: datetime
    created_at: datetime
    updated_at: datetime
    resolved_at: datetime | None
    version: int


@dataclass(frozen=True)
class IncidentDetailsDTO(IncidentDTO):
    service_ids: list[UUID]


@dataclass(frozen=True)
class IncidentCounts:
    open_incidents: int
    critical_incidents: int
    active_investigations: int
    resolved_last_24h: int
