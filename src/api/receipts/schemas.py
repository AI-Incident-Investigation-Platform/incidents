from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict


class ReceiptView(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    kind: str
    status: str
    reason: str | None
    resource_id: UUID | None
    incident_id: UUID | None
    received_at: datetime
    processed_at: datetime | None
