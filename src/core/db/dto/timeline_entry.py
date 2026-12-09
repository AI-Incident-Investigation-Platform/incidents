from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from src.core.db.enums import TimelineMilestone


@dataclass(frozen=True)
class TimelineMilestoneDTO:
    id: UUID
    incident_id: UUID
    investigation_id: UUID | None
    event_type: TimelineMilestone
    occurred_at: datetime
