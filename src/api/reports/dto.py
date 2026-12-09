from dataclasses import dataclass

from pydantic import JsonValue

# Сохранённые payload читаются без преобразования схемы исторических данных.
type JsonObject = dict[str, JsonValue]


@dataclass(frozen=True)
class ReportPageDTO[T]:
    items: list[T]
    next_cursor: str | None


@dataclass(frozen=True)
class ReportIncidentDTO:
    id: str
    project_id: str
    title: str
    severity: str
    status: str


@dataclass(frozen=True)
class InternalReportDTO:
    report: JsonObject
    incident: ReportIncidentDTO


@dataclass(frozen=True)
class ReportAlertDTO:
    id: str
    incident_id: str
    source: str
    source_event_id: str
    severity: str
    title: str
    started_at: str
    received_at: str
    labels: dict[str, str]
