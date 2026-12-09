from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict

Severity = Literal["critical", "high", "medium", "low"]


class IncidentView(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    title: str
    description: str | None
    project_id: UUID
    environment_id: UUID
    service_ids: list[UUID]
    severity: Severity
    status: str
    source: str
    detected_at: datetime
    created_at: datetime
    updated_at: datetime
    resolved_at: datetime | None
    version: int
