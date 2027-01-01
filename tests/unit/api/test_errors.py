from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import httpx
import pytest
from aiip_kit.access.model import Principal
from aiip_kit.errors import PermissionDeniedError
from asyncpg.exceptions import DivisionByZeroError, LockNotAvailableError
from sqlalchemy.exc import DBAPIError, SQLAlchemyError
from sqlalchemy.exc import TimeoutError as PoolTimeout

from src.api.auth import BrowserAuth
from src.api.incidents.service import IncidentService
from src.core.errors import IncidentConflict
from tests.support.app import app_with_dependencies


@pytest.mark.asyncio
@pytest.mark.case(id="INC-ERR-001")
async def test_errors_follow_the_problem_contract_with_request_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    principal = Principal(user_id=uuid4(), session_id=uuid4())
    incidents = Mock(spec=IncidentService)
    incidents.change_status = AsyncMock(side_effect=PermissionDeniedError("incident.manage"))

    async def authenticate(token: str | None) -> Principal:
        return principal

    app = app_with_dependencies(
        monkeypatch, {IncidentService: incidents, BrowserAuth: BrowserAuth(authenticate)}
    )
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(
        transport=transport,
        base_url="http://test",
        cookies={"access_token": "test-session"},
        headers={"Origin": "http://localhost"},
    ) as client:
        forbidden = await client.patch(
            f"/api/v1/incidents/{uuid4()}/status", json={"status": "resolved"}
        )
        assert forbidden.status_code == 403
        error = forbidden.json()["error"]
        assert set(error) == {"code", "message", "request_id"}
        assert error["code"] == "permission_denied" and error["message"]
        assert forbidden.headers["x-request-id"] == error["request_id"]

        retried = await client.patch(
            f"/api/v1/incidents/{uuid4()}/status",
            json={"status": "resolved"},
            headers={"X-Request-ID": "my-request-42"},
        )
        assert retried.json()["error"]["request_id"] == "my-request-42"


@pytest.mark.asyncio
@pytest.mark.case(id="INC-ERR-002")
async def test_conflicts_and_validation_follow_the_same_envelope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    principal = Principal(user_id=uuid4(), session_id=uuid4())
    incidents = Mock(spec=IncidentService)
    incidents.add_review = AsyncMock(
        side_effect=IncidentConflict("Review возможен после окончания")
    )

    async def authenticate(token: str | None) -> Principal:
        return principal

    app = app_with_dependencies(
        monkeypatch, {IncidentService: incidents, BrowserAuth: BrowserAuth(authenticate)}
    )
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(
        transport=transport,
        base_url="http://test",
        cookies={"access_token": "test-session"},
        headers={"Origin": "http://localhost"},
    ) as client:
        conflict = await client.post(
            f"/api/v1/incidents/{uuid4()}/reviews",
            json={"investigation_id": str(uuid4()), "decision": "confirmed", "comment": "ok"},
        )
        assert conflict.status_code == 409
        assert conflict.json()["error"]["code"] == "incident.conflict"
        assert "окончания" in conflict.json()["error"]["message"]

        malformed = await client.post(
            f"/api/v1/incidents/{uuid4()}/reviews", json={"comment": "ok"}
        )
        assert malformed.status_code == 422
        error = malformed.json()["error"]
        assert error["code"] == "invalid_request"
        assert error["details"] == {
            "errors": [
                {"field": "body.investigation_id", "message": "Field required"},
                {"field": "body.decision", "message": "Field required"},
            ]
        }
        missing_project = await client.get("/api/v1/overview")
        assert missing_project.status_code == 422
        assert missing_project.json()["error"]["details"] == {
            "errors": [{"field": "query.project_id", "message": "Field required"}]
        }

        invalid_version = await client.patch(
            f"/api/v1/incidents/{uuid4()}",
            json={"title": "Новый заголовок"},
            headers={"If-Match": "invalid"},
        )
        assert invalid_version.status_code == 422
        assert invalid_version.json()["error"]["message"] == "Неверный If-Match"
        incidents.patch.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.case(id="INC-ERR-003")
@pytest.mark.parametrize("incoming_id", [None, "client-request-42"])
@pytest.mark.parametrize(
    ("failure", "busy"),
    [
        (RuntimeError("internal diagnostic"), False),
        (ValueError("internal diagnostic"), False),
        (SQLAlchemyError("internal diagnostic"), False),
        (PoolTimeout("internal diagnostic"), True),
        (DBAPIError("INSERT", None, LockNotAvailableError("internal diagnostic")), True),
        (DBAPIError("SELECT", None, DivisionByZeroError()), False),
        (DBAPIError(None, None, LockNotAvailableError()), False),
        (DBAPIError("INSERT", None, LockNotAvailableError(), connection_invalidated=True), False),
        (DBAPIError("SELECT FOR UPDATE NOWAIT", None, LockNotAvailableError()), False),
    ],
)
async def test_unexpected_error_keeps_request_id(
    incoming_id: str | None,
    failure: Exception,
    busy: bool,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    principal = Principal(user_id=uuid4(), session_id=uuid4())
    incidents = Mock(spec=IncidentService)
    incidents.get = AsyncMock(side_effect=failure)

    async def authenticate(token: str | None) -> Principal:
        return principal

    app = app_with_dependencies(
        monkeypatch, {IncidentService: incidents, BrowserAuth: BrowserAuth(authenticate)}
    )
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    headers = {"X-Request-ID": incoming_id} if incoming_id is not None else {}
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.get(f"/api/v1/incidents/{uuid4()}", headers=headers)

    assert response.status_code == (503 if busy else 500)
    request_id = response.headers["X-Request-ID"]
    assert response.headers.get_list("X-Request-ID") == [request_id]
    if incoming_id is None:
        assert UUID(request_id).version == 4
    else:
        assert request_id == incoming_id
    assert response.json() == {
        "error": {
            "code": "dependency_unavailable" if busy else "internal_error",
            "message": "База данных занята" if busy else "Внутренняя ошибка",
            "request_id": request_id,
        }
    }
    (error_log,) = caplog.records
    assert error_log.__dict__["request_id"] == request_id
    assert "internal diagnostic" not in caplog.text
    if isinstance(failure, SQLAlchemyError):
        assert type(failure).__name__ in error_log.getMessage()
        assert error_log.__dict__["event"] == "http.database_error"
