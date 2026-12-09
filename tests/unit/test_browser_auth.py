from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import httpx
import pytest
from aiip_kit.access.model import Principal
from aiip_kit.errors import NotAuthenticatedError

from src.api.auth import BrowserAuth
from src.api.incidents.service import IncidentService
from src.api.reports.service import ReportService
from src.core.errors import IncidentNotFound
from tests.support.app import app_with_dependencies


@pytest.mark.asyncio
@pytest.mark.case(id="INC-AUTH-001")
async def test_browser_reads_with_cookie_and_rejects_bearer_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    incident_id = uuid4()
    investigation_id = uuid4()
    principal = Principal(user_id=uuid4(), session_id=uuid4())
    incidents = Mock(spec=IncidentService)
    incidents.get = AsyncMock(side_effect=IncidentNotFound)
    reports = Mock(spec=ReportService)
    reports.events = AsyncMock(return_value={"items": [], "next_cursor": None})

    async def authenticate(token: str | None) -> Principal:
        if token != "test-session":
            raise NotAuthenticatedError
        return principal

    app = app_with_dependencies(
        monkeypatch,
        {
            IncidentService: incidents,
            BrowserAuth: BrowserAuth(authenticate),
            ReportService: reports,
        },
    )
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        events_path = f"/api/v1/investigations/{investigation_id}/events"
        rejected = await client.get(events_path, headers={"Authorization": "Bearer test-session"})
        assert rejected.status_code == 401
        reports.events.assert_not_awaited()

        client.cookies.set("access_token", "test-session")
        response = await client.get(events_path)
        assert response.status_code == 200
        reports.events.assert_awaited_once_with(
            principal, investigation_id, after_sequence=0, limit=50
        )

        missing = await client.get(f"/api/v1/incidents/{incident_id}")
        assert missing.status_code == 404
        incidents.get.assert_awaited_once_with(principal, incident_id)


@pytest.mark.asyncio
@pytest.mark.case(id="INC-AUTH-002")
async def test_browser_writes_require_allowed_origin_even_with_a_bearer_header(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    authenticate = AsyncMock()
    app = app_with_dependencies(
        monkeypatch,
        {IncidentService: Mock(spec=IncidentService), BrowserAuth: BrowserAuth(authenticate)},
    )
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(
        transport=transport, base_url="https://localhost", cookies={"access_token": "test-session"}
    ) as client:
        missing = await client.post("/api/v1/incidents", json={})
        assert missing.status_code == 403
        foreign = await client.post(
            "/api/v1/incidents",
            json={},
            headers={"Origin": "https://other.test", "Authorization": "Bearer test-session"},
        )
        assert foreign.status_code == 403
        assert foreign.json()["error"]["code"] == "security.origin_forbidden"
        authenticate.assert_not_awaited()

        allowed = await client.post(
            "/api/v1/incidents", json={}, headers={"Origin": "https://localhost"}
        )
        assert allowed.status_code == 422
