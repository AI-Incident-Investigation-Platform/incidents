from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import httpx
import pytest
from aiip_kit.access.checker import FakeAccessChecker
from aiip_kit.access.model import Principal
from aiip_kit.errors import NotAuthenticatedError
from dishka import Provider, Scope, make_async_container
from dishka.integrations.fastapi import setup_dishka
from fastapi import FastAPI

from src.api import internal_router
from src.api.auth import BrowserAuth
from src.api.errors import register_error_handlers
from src.api.incidents.service import IncidentService
from src.api.middleware import RequestIdMiddleware


@pytest.mark.asyncio
@pytest.mark.case(id="INC-REV-006")
@pytest.mark.parametrize("status", [204, 401, 403, 404])
async def test_review_target(status: int) -> None:
    project, review = uuid4(), uuid4()
    principal = Principal(uuid4(), uuid4())

    async def authenticate(token: str | None) -> Principal:
        if token != "user":
            raise NotAuthenticatedError
        return principal

    access = FakeAccessChecker()
    access.allow(project, principal.user_id, "report.read" if status == 403 else "review.write")
    uow = AsyncMock()
    uow.reviews.exists_in_project.return_value = status != 404
    service = IncidentService(uow, access, topology=Mock(), catalog=Mock())
    provider = Provider(scope=Scope.APP)
    provider.from_context(BrowserAuth)
    provider.from_context(IncidentService)
    container = make_async_container(
        provider, context={BrowserAuth: BrowserAuth(authenticate), IncidentService: service}
    )
    app = FastAPI()
    setup_dishka(container, app)
    app.add_middleware(RequestIdMiddleware)
    app.include_router(internal_router)
    register_error_handlers(app)
    headers = {"Cookie": "access_token=user"} if status == 401 else {"Authorization": "Bearer user"}
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.get(
                f"/internal/v1/projects/{project}/reviews/{review}", headers=headers
            )
    finally:
        await container.close()
    assert response.status_code == status
    if status == 204:
        assert response.content == b""
    if status in {401, 403}:
        uow.reviews.exists_in_project.assert_not_awaited()
    else:
        uow.reviews.exists_in_project.assert_awaited_once_with(project, review)
