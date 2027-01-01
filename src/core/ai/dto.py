from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from uuid import UUID

from src.core.db.dto.incident import IncidentDetailsDTO
from src.core.projects.context_dto import ContextDeploymentDTO, ContextServiceDTO


@dataclass(frozen=True)
class ExecutionBudgetDTO:
    max_steps: int
    max_tool_calls: int
    timeout_seconds: int


@dataclass(frozen=True)
class InvestigationDetailsDTO:
    id: UUID
    incident_id: UUID
    project_id: UUID
    environment_id: UUID
    status: str
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    attempt: int
    parent_investigation_id: UUID | None
    current_step: int
    tool_calls_count: int
    budget: ExecutionBudgetDTO
    failure_code: str | None
    failure_message: str | None
    cancel_requested: bool


@dataclass(frozen=True)
class StartRequestDTO:
    investigation_id: UUID
    incident_id: UUID
    project_id: UUID
    environment_id: UUID
    service_ids: tuple[UUID, ...]
    detected_at: datetime
    alert_summary: str
    budget: ExecutionBudgetDTO
    attempt: int
    parent_investigation_id: UUID | None

    def to_payload(self) -> dict:
        detected_at = self.detected_at.astimezone(UTC)
        return {
            "schema_version": "1.0",
            "investigation_id": str(self.investigation_id),
            "incident_id": str(self.incident_id),
            "project_id": str(self.project_id),
            "environment_id": str(self.environment_id),
            "service_ids": [str(value) for value in self.service_ids],
            "detected_at": detected_at.isoformat(),
            "window": {
                "from": (detected_at - timedelta(minutes=30)).isoformat(),
                "to": (detected_at + timedelta(minutes=5)).isoformat(),
            },
            "alert_summary": self.alert_summary,
            "budget": asdict(self.budget),
            "attempt": self.attempt,
            "parent_investigation_id": (
                str(self.parent_investigation_id) if self.parent_investigation_id else None
            ),
        }


@dataclass(frozen=True)
class InvestigationEventDTO:
    event_id: UUID
    investigation_id: UUID
    incident_id: UUID
    sequence: int
    type: str
    occurred_at: datetime
    current_step: int | None
    tool_calls_count: int | None
    payload: dict


@dataclass(frozen=True)
class CallbackReportDTO:
    summary: str
    root_cause: str | None
    remediation: list[str]


@dataclass(frozen=True)
class CallbackHypothesisDTO:
    id: UUID
    title: str
    explanation: str
    status: str
    confidence: str


@dataclass(frozen=True)
class CallbackEvidenceDTO:
    id: UUID
    source_type: str
    title: str
    payload: dict


@dataclass(frozen=True)
class CallbackTimelineDTO:
    id: UUID
    event_type: str
    title: str
    description: str
    service_ids: list[str]
    source: dict
    causality: str
    occurred_at: datetime


@dataclass(frozen=True)
class InvestigationResultDTO:
    investigation_id: UUID
    incident_id: UUID
    status: str
    finished_at: datetime
    error: str | None
    report: CallbackReportDTO | None
    hypotheses: list[CallbackHypothesisDTO]
    evidence: list[CallbackEvidenceDTO]
    timeline: list[CallbackTimelineDTO]
    payload: dict


@dataclass(frozen=True)
class CallbackAckDTO:
    accepted: bool
    deduplicated: bool


@dataclass(frozen=True)
class ContextWindowDTO:
    start: datetime
    end: datetime


@dataclass(frozen=True)
class IncidentContextDTO:
    incident: IncidentDetailsDTO
    services: list[ContextServiceDTO]
    deployments: list[ContextDeploymentDTO]
    window: ContextWindowDTO
