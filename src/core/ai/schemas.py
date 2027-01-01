from typing import Literal, Self
from uuid import UUID

from pydantic import AnyUrl, AwareDatetime, BaseModel, ConfigDict, Field, StrictInt, model_validator

from src.core.ai.dto import (
    CallbackEvidenceDTO,
    CallbackHypothesisDTO,
    CallbackReportDTO,
    CallbackTimelineDTO,
    ExecutionBudgetDTO,
    InvestigationEventDTO,
    InvestigationResultDTO,
)


class InvestigationEventIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: Literal["1.0"]
    event_id: UUID
    investigation_id: UUID
    incident_id: UUID
    sequence: StrictInt = Field(ge=1)
    type: Literal[
        "investigation.pending",
        "investigation.started",
        "investigation.progress",
        "tool.started",
        "tool.completed",
        "tool.failed",
        "hypothesis.updated",
        "evidence.added",
        "investigation.completed",
        "investigation.inconclusive",
        "investigation.failed",
        "investigation.timed_out",
        "investigation.canceled",
    ]
    occurred_at: AwareDatetime
    data: dict

    @staticmethod
    def _counter(value: object) -> int | None:
        if type(value) is int and 0 <= value < 2**31:
            return value
        return None

    def to_dto(self) -> InvestigationEventDTO:
        progress = self.data if self.type == "investigation.progress" else {}
        return InvestigationEventDTO(
            event_id=self.event_id,
            investigation_id=self.investigation_id,
            incident_id=self.incident_id,
            sequence=self.sequence,
            type=self.type,
            occurred_at=self.occurred_at,
            current_step=self._counter(progress.get("step", progress.get("current_step"))),
            tool_calls_count=self._counter(progress.get("tool_calls_count")),
            payload=self.model_dump(mode="json"),
        )


class SourceLinkIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    source_type: Literal[
        "elasticsearch",
        "docker",
        "loki",
        "prometheus",
        "tempo",
        "github",
        "kubernetes",
        "deployment",
        "healthcheck",
        "manual",
        "docs_rag",
        "incident_memory",
    ]
    source_id: str | None = None
    url: AnyUrl | None = None
    observed_at: AwareDatetime | None = None
    metadata: dict[str, str | int | float | bool | None] = Field(default_factory=dict)


class HypothesisIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: UUID
    investigation_id: UUID
    title: str = Field(max_length=300)
    explanation: str
    status: Literal["pending", "supported", "rejected"]
    confidence: Literal["high", "medium", "low"]
    evidence_ids: list[UUID]
    updated_at: AwareDatetime


class EvidenceIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: UUID
    investigation_id: UUID
    source: SourceLinkIn
    title: str = Field(max_length=300)
    summary: str
    excerpt: str | None = None
    service_ids: list[UUID]
    hypothesis_ids: list[UUID]
    collected_at: AwareDatetime
    confidence_note: str | None = None


class ResultTimelineEntryIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: UUID
    incident_id: UUID
    investigation_id: UUID | None = None
    occurred_at: AwareDatetime
    event_type: str = Field(max_length=64)
    title: str = Field(max_length=300)
    description: str
    service_ids: list[UUID]
    source: SourceLinkIn
    causality: Literal["observed", "correlated", "supported_cause", "unknown"]


class RcaReportIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: UUID
    incident_id: UUID
    investigation_id: UUID
    outcome: Literal["completed", "inconclusive"]
    summary: str
    symptoms: list[str]
    root_cause: str | None
    root_cause_service_ids: list[UUID]
    causal_chain: list[str]
    hypothesis_ids: list[UUID]
    evidence_ids: list[UUID]
    timeline_entry_ids: list[UUID]
    confidence: Literal["high", "medium", "low"]
    remediation: list[str]
    prevention: list[str]
    limitations: list[str]
    generated_at: AwareDatetime

    @model_validator(mode="after")
    def completed_report_has_cause_and_evidence(self) -> Self:
        if self.outcome == "completed" and (
            self.root_cause is None or not self.root_cause.strip() or not self.evidence_ids
        ):
            raise ValueError("Для completed RCA нужны root_cause и ссылки на Evidence")
        return self


class AIResultIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: Literal["1.0"]
    event_id: UUID
    investigation_id: UUID
    incident_id: UUID
    status: Literal["completed", "inconclusive", "failed", "timed_out", "canceled"]
    finished_at: AwareDatetime
    report: RcaReportIn | None
    hypotheses: list[HypothesisIn] = Field(max_length=3)
    evidence: list[EvidenceIn]
    timeline: list[ResultTimelineEntryIn]
    error: str | None = None

    @model_validator(mode="after")
    def validate_artifact_graph(self) -> Self:
        hypothesis_ids = self._unique_ids([item.id for item in self.hypotheses], "hypotheses")
        evidence_ids = self._unique_ids([item.id for item in self.evidence], "evidence")
        timeline_ids = self._unique_ids([item.id for item in self.timeline], "timeline")
        for hypothesis in self.hypotheses:
            if hypothesis.investigation_id != self.investigation_id:
                raise ValueError("Hypothesis относится к другому расследованию")
            if not set(hypothesis.evidence_ids) <= evidence_ids:
                raise ValueError("Hypothesis ссылается на отсутствующее Evidence")
        for evidence in self.evidence:
            if evidence.investigation_id != self.investigation_id:
                raise ValueError("Evidence относится к другому расследованию")
            if not set(evidence.hypothesis_ids) <= hypothesis_ids:
                raise ValueError("Evidence ссылается на отсутствующую Hypothesis")
        for entry in self.timeline:
            if entry.incident_id != self.incident_id or entry.investigation_id not in {
                None,
                self.investigation_id,
            }:
                raise ValueError("Timeline относится к другому инциденту или расследованию")
        if self.status in {"completed", "inconclusive"} and self.report is None:
            raise ValueError("Для completed/inconclusive обязателен RCA")
        if self.report is not None:
            if self.report.incident_id != self.incident_id or (
                self.report.investigation_id != self.investigation_id
            ):
                raise ValueError("RCA относится к другому инциденту или расследованию")
            if self.report.outcome != self.status:
                raise ValueError("RCA outcome не совпадает со статусом результата")
            if not set(self.report.hypothesis_ids) <= hypothesis_ids:
                raise ValueError("RCA ссылается на отсутствующую Hypothesis")
            if not set(self.report.evidence_ids) <= evidence_ids:
                raise ValueError("RCA ссылается на отсутствующее Evidence")
            if not set(self.report.timeline_entry_ids) <= timeline_ids:
                raise ValueError("RCA ссылается на отсутствующую запись Timeline")
        return self

    @staticmethod
    def _unique_ids(values: list[UUID], collection: str) -> set[UUID]:
        unique = set(values)
        if len(unique) != len(values):
            raise ValueError(f"Повтор id в {collection}")
        return unique

    def to_dto(self) -> InvestigationResultDTO:
        return InvestigationResultDTO(
            investigation_id=self.investigation_id,
            incident_id=self.incident_id,
            status=self.status,
            finished_at=self.finished_at,
            error=self.error,
            report=CallbackReportDTO(
                self.report.summary, self.report.root_cause, self.report.remediation
            )
            if self.report is not None
            else None,
            hypotheses=[
                CallbackHypothesisDTO(
                    item.id, item.title, item.explanation, item.status, item.confidence
                )
                for item in self.hypotheses
            ],
            evidence=[
                CallbackEvidenceDTO(
                    item.id, item.source.source_type, item.title, item.model_dump(mode="json")
                )
                for item in self.evidence
            ],
            timeline=[
                CallbackTimelineDTO(
                    id=item.id,
                    event_type=item.event_type,
                    title=item.title,
                    description=item.description,
                    service_ids=[str(value) for value in item.service_ids],
                    source=item.source.model_dump(mode="json", exclude_none=True),
                    causality=item.causality,
                    occurred_at=item.occurred_at,
                )
                for item in self.timeline
            ],
            payload=self.model_dump(mode="json"),
        )


class ExecutionBudget(BaseModel):
    max_steps: int = Field(default=20, ge=1, le=20)
    max_tool_calls: int = Field(default=40, ge=1, le=40)
    timeout_seconds: int = Field(default=1200, ge=1, le=1200)

    def to_dto(self) -> ExecutionBudgetDTO:
        return ExecutionBudgetDTO(self.max_steps, self.max_tool_calls, self.timeout_seconds)
