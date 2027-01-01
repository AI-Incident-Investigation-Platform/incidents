import json
from datetime import datetime
from uuid import uuid7

import httpx
import pytest

from src.core.ai.client import AiBusy, AiUncertain, HttpAiClient
from src.core.ai.dto import ExecutionBudgetDTO, StartRequestDTO
from src.core.ai.schemas import AIResultIn
from tests.support.ai import result_payload


async def token(action: str) -> str:
    return f"test-{action}"


@pytest.mark.asyncio
@pytest.mark.case(id="INC-AI-015")
@pytest.mark.parametrize("source", ["elasticsearch", "docker", "loki", "kubernetes"])
async def test_investigation_http_contract(source: str) -> None:
    run_id, incident_id = uuid7(), uuid7()
    start = StartRequestDTO(
        investigation_id=run_id,
        incident_id=incident_id,
        project_id=uuid7(),
        environment_id=uuid7(),
        service_ids=(uuid7(),),
        detected_at=datetime.fromisoformat("2026-10-19T17:35:00+03:00"),
        alert_summary="HTTP 500",
        budget=ExecutionBudgetDTO(20, 40, 1200),
        attempt=1,
        parent_investigation_id=None,
    ).to_payload()
    assert start["detected_at"] == "2026-10-19T14:35:00+00:00"
    assert start["window"] == {
        "from": "2026-10-19T14:05:00+00:00",
        "to": "2026-10-19T14:40:00+00:00",
    }
    assert start["parent_investigation_id"] is None
    result = result_payload(incident_id, run_id)
    result["evidence"][0]["source"]["source_type"] = source
    result["timeline"][0]["source"]["source_type"] = source
    path = "/internal/v1/investigations"

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path == path:
            assert request.method == "POST" and json.loads(request.content) == start
            assert request.headers["Idempotency-Key"] == str(run_id)
            assert request.headers["Authorization"] == "Bearer test-start"
            return httpx.Response(
                202,
                json={
                    "investigation_id": str(run_id),
                    "status": "pending",
                    "accepted_at": "2026-10-19T14:40:01Z",
                },
            )
        if request.url.path == f"{path}/{run_id}/cancel":
            assert request.method == "POST"
            assert request.headers["Authorization"] == "Bearer test-cancel"
            return httpx.Response(202, json={"investigation_id": str(run_id), "status": "running"})
        assert request.method == "GET"
        assert request.headers["Authorization"] == "Bearer test-readback"
        if request.url.path == f"{path}/{run_id}":
            return httpx.Response(
                200, json={"id": str(run_id), "status": "completed", "cancel_requested": True}
            )
        assert request.url.path == f"{path}/{run_id}/result"
        return httpx.Response(200, json=result)

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
        ai = HttpAiClient(http, "http://ai.test/", token)
        assert await ai.start(start) == "pending"
        await ai.cancel(run_id)
        assert await ai.readback(run_id) == "completed"
        parsed = AIResultIn.model_validate(await ai.result(run_id)).to_dto()
        assert parsed.evidence[0].source_type == source
        assert parsed.timeline[0].source["source_type"] == source


@pytest.mark.asyncio
@pytest.mark.case(id="INC-AI-016")
async def test_busy_missing_and_invalid_responses() -> None:
    run_id = uuid7()
    responses = iter(
        [
            httpx.Response(429, headers={"Retry-After": "17"}),
            httpx.Response(404),
            httpx.Response(409),
            httpx.Response(
                202,
                json={
                    "investigation_id": str(run_id),
                    "status": "cancel_requested",
                    "requested_at": "2026-10-19T14:40:02Z",
                },
            ),
            httpx.Response(200, json={"id": str(run_id), "status": "unknown"}),
            httpx.Response(202, json={"investigation_id": str(uuid7()), "status": "running"}),
            httpx.Response(202, json={"investigation_id": str(run_id), "status": None}),
            httpx.Response(200, json={"investigation_id": str(uuid7())}),
        ]
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(lambda _: next(responses))) as http:
        ai = HttpAiClient(http, "http://ai.test", token)
        with pytest.raises(AiBusy) as busy:
            await ai.start({"investigation_id": str(run_id)})
        assert busy.value.retry_after == 17
        assert await ai.readback(run_id) is None
        assert await ai.result(run_id) is None
        await ai.cancel(run_id)
        with pytest.raises(AiUncertain):
            await ai.readback(run_id)
        with pytest.raises(AiUncertain):
            await ai.cancel(run_id)
        with pytest.raises(AiUncertain):
            await ai.cancel(run_id)
        with pytest.raises(AiUncertain):
            await ai.result(run_id)
