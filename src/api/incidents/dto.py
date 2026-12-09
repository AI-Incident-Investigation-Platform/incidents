from dataclasses import dataclass, field
from datetime import datetime
from typing import TypedDict
from uuid import UUID

from src.core.db.dto.base import BaseDTO


@dataclass(frozen=True)
class CreateIncidentDTO:
    title: str
    project_id: UUID
    environment_id: UUID
    severity: str
    detected_at: datetime
    description: str | None = None
    service_ids: list[UUID] = field(default_factory=list)
    source: str = "manual"


class IncidentPatchDTO(TypedDict, total=False):
    title: str | None
    description: str | None
    severity: str | None
    service_ids: list[UUID] | None


@dataclass(frozen=True)
class ChangeIncidentStatusDTO:
    status: str
    comment: str | None = None


@dataclass(frozen=True)
class CreateReviewDTO:
    investigation_id: UUID
    decision: str
    comment: str
    corrected_root_cause: str | None = None


@dataclass(frozen=True)
class ReviewDTO(BaseDTO):
    id: UUID
    incident_id: UUID
    investigation_id: UUID
    reviewer_id: UUID
    decision: str
    corrected_root_cause: str | None
    comment: str
    created_at: datetime


@dataclass(frozen=True)
class TimelineEntryDTO(BaseDTO):
    id: UUID
    incident_id: UUID
    investigation_id: UUID | None
    event_type: str
    title: str
    description: str
    service_ids: list[UUID]
    source: dict
    causality: str
    occurred_at: datetime


@dataclass(frozen=True)
class PageDTO[Item]:
    items: list[Item]
    next_cursor: str | None


@dataclass(frozen=True)
class OverviewDTO:
    open_incidents: int
    critical_incidents: int
    active_investigations: int
    resolved_last_24h: int
    healthy_services: int
    total_services: int
    generated_at: datetime
