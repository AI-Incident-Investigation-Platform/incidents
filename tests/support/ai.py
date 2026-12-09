from copy import deepcopy
from datetime import UTC, datetime
from typing import Literal
from uuid import UUID, uuid7

from src.core.ai.schemas import RcaReportIn


def report(
    incident_id: UUID,
    investigation_id: UUID,
    *,
    outcome: Literal["completed", "inconclusive"] = "completed",
    summary: str = "Original RCA",
    root_cause: str | None = "Confirmed",
    evidence_ids: tuple[UUID, ...] = (),
) -> RcaReportIn:
    return RcaReportIn(
        id=uuid7(),
        incident_id=incident_id,
        investigation_id=investigation_id,
        outcome=outcome,
        summary=summary,
        symptoms=[],
        root_cause=root_cause,
        root_cause_service_ids=[],
        causal_chain=[],
        hypothesis_ids=[],
        evidence_ids=list(evidence_ids),
        timeline_entry_ids=[],
        confidence="low" if outcome == "inconclusive" else "high",
        remediation=[],
        prevention=[],
        limitations=["Недостаточно данных"] if outcome == "inconclusive" else [],
        generated_at=datetime.now(UTC),
    )


def result_payload(
    incident_id: UUID | None = None,
    run_id: UUID | None = None,
    *,
    summary: str = "Original RCA",
    root_cause: str = "Confirmed",
) -> dict:
    incident_id = incident_id or uuid7()
    run_id = run_id or uuid7()
    hypothesis_id, evidence_id, timeline_id = (uuid7() for _ in range(3))
    now = datetime.now(UTC).isoformat()
    rca = report(
        incident_id, run_id, summary=summary, root_cause=root_cause, evidence_ids=(evidence_id,)
    ).model_dump(mode="json")
    rca["hypothesis_ids"] = [str(hypothesis_id)]
    rca["timeline_entry_ids"] = [str(timeline_id)]
    source = {
        "source_type": "loki",
        "url": "https://logs.example.test/entry",
        "observed_at": now,
        "metadata": {"verified": True, "count": 1},
    }
    return {
        "schema_version": "1.0",
        "event_id": str(uuid7()),
        "incident_id": str(incident_id),
        "investigation_id": str(run_id),
        "status": "completed",
        "finished_at": now,
        "report": rca,
        "hypotheses": [
            {
                "id": str(hypothesis_id),
                "investigation_id": str(run_id),
                "title": "Pool exhausted",
                "explanation": "Observed connection errors",
                "status": "supported",
                "confidence": "high",
                "evidence_ids": [str(evidence_id)],
                "updated_at": now,
            }
        ],
        "evidence": [
            {
                "id": str(evidence_id),
                "investigation_id": str(run_id),
                "source": source,
                "title": "Connection error",
                "summary": "Observed failure",
                "service_ids": [],
                "hypothesis_ids": [str(hypothesis_id)],
                "collected_at": now,
            }
        ],
        "timeline": [
            {
                "id": str(timeline_id),
                "incident_id": str(incident_id),
                "investigation_id": str(run_id),
                "occurred_at": now,
                "event_type": "log.observed",
                "title": "Connection error",
                "description": "Failure observed",
                "service_ids": [],
                "source": source,
                "causality": "observed",
            }
        ],
    }


def malformed_result(kind: str) -> dict:
    body = result_payload()
    match kind:
        case "missing_report":
            body["report"] = None
        case "short_report":
            body["report"] = {"summary": "Insufficient report"}
        case "empty_root_cause":
            body["report"]["root_cause"] = "   "
        case "missing_cause":
            body["report"]["root_cause"] = None
        case "unproven_report":
            body["report"]["evidence_ids"] = []
        case "report_incident" | "report_investigation":
            field = "incident_id" if kind == "report_incident" else "investigation_id"
            body["report"][field] = str(uuid7())
        case "outcome":
            body["report"]["outcome"] = "inconclusive"
        case "unknown_hypothesis" | "unknown_evidence" | "unknown_timeline":
            field = {
                "unknown_hypothesis": "hypothesis_ids",
                "unknown_evidence": "evidence_ids",
                "unknown_timeline": "timeline_entry_ids",
            }[kind]
            body["report"][field] = [str(uuid7())]
        case "hypothesis_scope" | "evidence_scope" | "timeline_scope":
            collection = kind.split("_")[0]
            field = {"hypothesis": "hypotheses", "evidence": "evidence", "timeline": "timeline"}[
                collection
            ]
            body[field][0]["investigation_id"] = str(uuid7())
        case "timeline_incident":
            body["timeline"][0]["incident_id"] = str(uuid7())
        case "hypothesis_evidence":
            body["hypotheses"][0]["evidence_ids"] = [str(uuid7())]
        case "evidence_hypothesis":
            body["evidence"][0]["hypothesis_ids"] = [str(uuid7())]
        case "duplicate_hypothesis" | "duplicate_evidence" | "duplicate_timeline":
            field = {
                "duplicate_hypothesis": "hypotheses",
                "duplicate_evidence": "evidence",
                "duplicate_timeline": "timeline",
            }[kind]
            body[field].append(deepcopy(body[field][0]))
        case "bad_uuid":
            body["evidence"][0]["id"] = "not-a-uuid"
        case "bad_date":
            body["report"]["generated_at"] = "2026-12-04T10:00:00"
        case "bad_source":
            body["evidence"][0]["source"] = {"source_type": "shell"}
        case "bad_url":
            body["evidence"][0]["source"] = {"source_type": "loki", "url": "not a URL"}
        case "bad_metadata":
            body["evidence"][0]["source"] = {"source_type": "loki", "metadata": {"x": []}}
        case "bad_confidence":
            body["hypotheses"][0]["confidence"] = 0.9
        case "bad_hypothesis_status":
            body["hypotheses"][0]["status"] = "confirmed"
        case "bad_causality":
            body["timeline"][0]["causality"] = "certain"
        case "long_hypothesis_title" | "long_evidence_title" | "long_timeline_title":
            field = {
                "long_hypothesis_title": "hypotheses",
                "long_evidence_title": "evidence",
                "long_timeline_title": "timeline",
            }[kind]
            body[field][0]["title"] = "x" * 301
        case "long_event_type":
            body["timeline"][0]["event_type"] = "x" * 65
        case "four_hypotheses":
            body["hypotheses"] *= 4
        case "extra_field":
            body["report"]["private_prompt"] = "Not part of the contract"
        case "error_with_report":
            body["status"] = "failed"
        case _:
            raise AssertionError(kind)
    return body
