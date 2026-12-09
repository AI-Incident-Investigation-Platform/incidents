from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from src.core.db.dto.base import BaseDTO


@dataclass(frozen=True)
class IngestReceiptDTO(BaseDTO):
    id: UUID
    project_id: UUID
    kind: str
    status: str
    reason: str | None
    resource_id: UUID | None
    incident_id: UUID | None
    received_at: datetime
    processed_at: datetime | None
