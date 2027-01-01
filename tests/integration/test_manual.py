import base64
import json
import os
from datetime import UTC, datetime
from urllib.parse import urlparse
from uuid import uuid7

import httpx
import pytest
from aiip_kit.access.checker import FakeAccessChecker
from aiip_kit.access.model import Principal
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from src.api.auth import BrowserAuth
from src.api.incidents.service import IncidentService
from src.core.db.models import outbox
from src.core.projects.topology import ProjectsTopology
from tests.support.app import app_with_dependencies
from tests.support.catalog import CatalogTransport


@pytest.mark.asyncio
@pytest.mark.case(id="INC-MAN-006")
async def test_manual_incident_create_patch_and_resolve(monkeypatch: pytest.MonkeyPatch) -> None:
    url = os.environ.get("AIIP_TEST_DATABASE_URL")
    if not url:
        pytest.skip("AIIP_TEST_DATABASE_URL is required")
    if not urlparse(url).path.lstrip("/").startswith("incidents_test"):
        raise RuntimeError("Integration test requires an incidents_test database")
    engine = create_async_engine(url)
    project_id, environment_id, user_id, session_id, service_id = (uuid7() for _ in range(5))
    principal = Principal(user_id=user_id, session_id=session_id)
    access = FakeAccessChecker()
    access.allow(project_id, user_id, "project.read", "incident.manage", "report.read")

    async def authenticate(token: str | None) -> Principal:
        assert token == "test-session"
        return principal

    calls: list[str | None] = []

    def projects(request: httpx.Request) -> httpx.Response:
        assert request.url.path == f"/internal/v1/projects/{project_id}/health-counts"
        assert request.headers["Authorization"] == "Bearer test-session"
        calls.append(request.url.params.get("environment_id"))
        if len(calls) == 3:
            return httpx.Response(503)
        if len(calls) == 4:
            return httpx.Response(200, json={"healthy_services": 3, "total_services": 2})
        total = 1 if "environment_id" in request.url.params else 1002
        return httpx.Response(200, json={"healthy_services": 1, "total_services": total})

    try:
        async with engine.connect() as connection:
            transaction = await connection.begin()
            projects_http = httpx.AsyncClient(transport=httpx.MockTransport(projects))
            try:
                sessions = async_sessionmaker(
                    bind=connection, join_transaction_mode="create_savepoint"
                )
                app = app_with_dependencies(
                    monkeypatch,
                    {BrowserAuth: BrowserAuth(authenticate)},
                    sessions=sessions,
                    request_services={
                        IncidentService: lambda uow: IncidentService(
                            uow,
                            access,
                            topology=ProjectsTopology(projects_http, "http://projects"),
                            catalog=CatalogTransport(
                                [environment_id], [(service_id, environment_id)]
                            ).client(),
                        ),
                    },
                )
                transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(
                    transport=transport,
                    base_url="http://test",
                    cookies={"access_token": "test-session"},
                    headers={"Origin": "http://localhost"},
                ) as client:
                    created = await client.post(
                        "/api/v1/incidents",
                        headers={"Idempotency-Key": str(uuid7())},
                        json={
                            "title": "Ошибка API",
                            "project_id": str(project_id),
                            "environment_id": str(environment_id),
                            "service_ids": [str(service_id)],
                            "severity": "high",
                            "detected_at": datetime.now(UTC).isoformat(),
                        },
                    )
                    assert created.status_code == 201, created.text
                    incident_id = created.json()["id"]
                    changed = await client.patch(
                        f"/api/v1/incidents/{incident_id}",
                        headers={"If-Match": "1"},
                        json={"description": "проверено"},
                    )
                    assert changed.status_code == 200, changed.text
                    assert changed.json()["version"] == 2
                    assert changed.json()["description"] == "проверено"
                    assert changed.json()["service_ids"] == [str(service_id)]
                    replay = await client.post(
                        "/api/v1/incidents",
                        headers={"Idempotency-Key": created.request.headers["Idempotency-Key"]},
                        json=json.loads(created.request.content),
                    )
                    assert replay.status_code == 201
                    assert replay.json() == created.json()
                    no_op = await client.patch(
                        f"/api/v1/incidents/{incident_id}",
                        headers={"If-Match": "2"},
                        json={"description": "проверено", "service_ids": [str(service_id)]},
                    )
                    assert no_op.json() == changed.json()
                    cleared = await client.patch(
                        f"/api/v1/incidents/{incident_id}",
                        headers={"If-Match": "2"},
                        json={"description": None},
                    )
                    assert cleared.status_code == 200, cleared.text
                    assert cleared.json()["description"] is None
                    assert cleared.json()["service_ids"] == [str(service_id)]
                    resolved = await client.patch(
                        f"/api/v1/incidents/{incident_id}/status", json={"status": "resolved"}
                    )
                    assert resolved.status_code == 200, resolved.text
                    assert resolved.json()["status"] == "resolved"
                    timeline = await client.get(f"/api/v1/incidents/{incident_id}/timeline")
                    assert timeline.status_code == 200
                    assert len(timeline.json()["items"]) == 4
                    timeline_page = await client.get(
                        f"/api/v1/incidents/{incident_id}/timeline", params={"limit": 1}
                    )
                    assert timeline_page.status_code == 200
                    assert timeline_page.json()["next_cursor"] is not None
                    timeline_next = await client.get(
                        f"/api/v1/incidents/{incident_id}/timeline",
                        params={"limit": 1, "cursor": timeline_page.json()["next_cursor"]},
                    )
                    assert timeline_next.status_code == 200
                    assert (
                        timeline_next.json()["items"][0]["id"]
                        != timeline_page.json()["items"][0]["id"]
                    )
                    matches = await client.get(
                        "/api/v1/incidents",
                        params={
                            "project_id": str(project_id),
                            "environment_id": str(environment_id),
                            "service_id": str(service_id),
                            "severity": "high",
                            "status": "resolved",
                            "search": "ошибка",
                            "sort": "detected_at_asc",
                        },
                    )
                    assert matches.status_code == 200, matches.text
                    assert [row["id"] for row in matches.json()["items"]] == [incident_id]
                    misses = await client.get(
                        "/api/v1/incidents",
                        params={"project_id": str(project_id), "service_id": str(uuid7())},
                    )
                    assert misses.json()["items"] == []
                    for sort in ("severity", "detected_at_desc"):
                        parts = [datetime.now(UTC).isoformat(), 42]
                        if sort == "severity":
                            parts.insert(0, 1)
                        cursor = base64.urlsafe_b64encode(json.dumps(parts).encode()).decode()
                        bad = await client.get(
                            "/api/v1/incidents",
                            params={"project_id": str(project_id), "sort": sort, "cursor": cursor},
                        )
                        assert bad.status_code == 422
                    async with sessions() as session:
                        messages = (
                            await session.execute(select(outbox.c.body, outbox.c.destination))
                        ).all()
                        assert [
                            destination["exchange"]
                            for body, destination in messages
                            if body["type"] == "incident.updated"
                        ] == ["incidents.live"] * 3
                        live_resolved = [
                            body
                            for body, destination in messages
                            if destination["exchange"] == "incidents.live"
                            and body["type"] == "incident.updated"
                            and body["data"]["incident"]["id"] == incident_id
                            and body["data"]["incident"]["status"] == "resolved"
                        ]
                        assert len(live_resolved) == 1
                        resolved_id = next(
                            body["message_id"]
                            for body, _ in messages
                            if body["type"] == "incident.resolved"
                        )
                        assert live_resolved[0]["causation_id"] == resolved_id
                        assert live_resolved[0]["data"] == {
                            "incident": resolved.json(),
                            "changed": ["status"],
                        }
                    critical = await client.post(
                        "/api/v1/incidents",
                        json={
                            "title": "Critical incident",
                            "project_id": str(project_id),
                            "environment_id": str(environment_id),
                            "service_ids": [],
                            "severity": "critical",
                            "detected_at": datetime.now(UTC).isoformat(),
                        },
                    )
                    assert critical.status_code == 201, critical.text
                    sorted_page = await client.get(
                        "/api/v1/incidents",
                        params={"project_id": str(project_id), "sort": "severity", "limit": 1},
                    )
                    assert sorted_page.status_code == 200, sorted_page.text
                    assert sorted_page.json()["items"][0]["id"] == critical.json()["id"]
                    assert sorted_page.json()["next_cursor"] is not None
                    sorted_next = await client.get(
                        "/api/v1/incidents",
                        params={
                            "project_id": str(project_id),
                            "sort": "severity",
                            "limit": 1,
                            "cursor": sorted_page.json()["next_cursor"],
                        },
                    )
                    assert sorted_next.status_code == 200, sorted_next.text
                    assert sorted_next.json()["items"][0]["id"] == incident_id
                    overview = await client.get(
                        "/api/v1/overview",
                        params={
                            "project_id": str(project_id),
                            "environment_id": str(environment_id),
                        },
                    )
                    assert overview.status_code == 200, overview.text
                    counts = overview.json()
                    assert counts["open_incidents"] == counts["critical_incidents"] == 1
                    assert counts["resolved_last_24h"] == 1
                    assert counts["active_investigations"] == 0
                    assert counts["healthy_services"] == counts["total_services"] == 1
                    params = {"project_id": str(project_id)}
                    whole = await client.get("/api/v1/overview", params=params)
                    assert whole.json()["total_services"] == 1002
                    assert calls == [str(environment_id), None]
                    for _ in range(2):
                        failed = await client.get("/api/v1/overview", params=params)
                        assert failed.status_code == 503
            finally:
                await projects_http.aclose()
                await transaction.rollback()
    finally:
        await engine.dispose()
