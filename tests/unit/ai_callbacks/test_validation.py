import pytest
from pydantic import ValidationError

from src.core.ai.schemas import AIResultIn, InvestigationEventIn
from tests.support.ai import malformed_result, result_payload


@pytest.mark.case(id="INC-AI-017")
@pytest.mark.parametrize(
    ("data", "step", "calls"),
    [
        ({"step": 3, "tool_calls_count": 2, "summary": "ok"}, 3, 2),
        ({"current_step": 1}, 1, None),
        ({"step": True, "tool_calls_count": "3"}, None, None),
        ({"step": -1, "tool_calls_count": 2**31}, None, None),
    ],
)
def test_progress_counters(data: dict, step: int | None, calls: int | None) -> None:
    result = result_payload()
    event = InvestigationEventIn.model_validate(
        {
            "schema_version": "1.0",
            "event_id": result["event_id"],
            "investigation_id": result["investigation_id"],
            "incident_id": result["incident_id"],
            "sequence": 1,
            "type": "investigation.progress",
            "occurred_at": result["finished_at"],
            "data": data,
        }
    ).to_dto()
    assert (event.current_step, event.tool_calls_count) == (step, calls)
    assert event.payload["data"] == data


@pytest.mark.case(id="INC-AI-008")
@pytest.mark.parametrize("status", ["completed", "inconclusive", "failed", "timed_out", "canceled"])
def test_result_contract_accepts_complete_artifact_graph(status: str) -> None:
    body = result_payload()
    body["status"] = status
    if status in {"completed", "inconclusive"}:
        body["report"]["outcome"] = status
    else:
        body["report"] = None
    parsed = AIResultIn.model_validate(body)
    assert parsed.status == status
    assert parsed.evidence[0].id in parsed.hypotheses[0].evidence_ids


@pytest.mark.case(id="INC-AI-009")
@pytest.mark.parametrize(
    "kind",
    [
        "missing_report",
        "short_report",
        "empty_root_cause",
        "missing_cause",
        "unproven_report",
        "report_incident",
        "report_investigation",
        "outcome",
        "unknown_hypothesis",
        "unknown_evidence",
        "unknown_timeline",
        "hypothesis_scope",
        "evidence_scope",
        "timeline_scope",
        "timeline_incident",
        "hypothesis_evidence",
        "evidence_hypothesis",
        "duplicate_hypothesis",
        "duplicate_evidence",
        "duplicate_timeline",
        "bad_uuid",
        "bad_date",
        "bad_source",
        "bad_url",
        "bad_metadata",
        "bad_confidence",
        "bad_hypothesis_status",
        "bad_causality",
        "long_hypothesis_title",
        "long_evidence_title",
        "long_timeline_title",
        "long_event_type",
        "four_hypotheses",
        "extra_field",
        "error_with_report",
    ],
)
def test_malformed_or_inconsistent_result_is_rejected(kind: str) -> None:
    with pytest.raises(ValidationError):
        AIResultIn.model_validate(malformed_result(kind))


@pytest.mark.case(id="INC-AI-010")
@pytest.mark.parametrize(
    ("kind", "sequence"),
    [("arbitrary.event", 1), ("investigation.started", True), ("tool.completed", 0)],
)
def test_event_envelope_rejects_unknown_kind_and_invalid_sequence(
    kind: str, sequence: int | bool
) -> None:
    result = result_payload()
    with pytest.raises(ValidationError):
        InvestigationEventIn.model_validate(
            {
                "schema_version": "1.0",
                "event_id": result["event_id"],
                "investigation_id": result["investigation_id"],
                "incident_id": result["incident_id"],
                "sequence": sequence,
                "type": kind,
                "occurred_at": result["finished_at"],
                "data": {},
            }
        )
