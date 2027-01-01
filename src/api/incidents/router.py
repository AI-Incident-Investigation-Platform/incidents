from datetime import datetime
from typing import Annotated, cast
from uuid import UUID

from dishka.integrations.fastapi import DishkaRoute, FromDishka
from fastapi import APIRouter, Cookie, Depends, Header, Query, Response, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import AwareDatetime

from src.api.auth import BrowserAuth, BrowserPrincipal
from src.api.incidents.dto import (
    ChangeIncidentStatusDTO,
    CreateIncidentDTO,
    CreateReviewDTO,
    IncidentPatchDTO,
)
from src.api.incidents.schemas import (
    IncidentCreate,
    IncidentPage,
    IncidentPatch,
    IncidentStatusChange,
    IncidentView,
    Overview,
    ReviewCreate,
    ReviewPage,
    ReviewView,
    TimelinePage,
    TimelineView,
)
from src.api.incidents.service import IncidentService
from src.core.errors import InvalidRequestError


def _build_router() -> APIRouter:
    router = APIRouter(prefix="/api/v1", tags=["incidents"], route_class=DishkaRoute)

    @router.get("/overview")
    async def overview(
        project_id: UUID,
        service: FromDishka[IncidentService],
        auth: FromDishka[BrowserAuth],
        environment_id: UUID | None = None,
        start: Annotated[AwareDatetime | None, Query(alias="from")] = None,
        end: Annotated[AwareDatetime | None, Query(alias="to")] = None,
        access_token: Annotated[str | None, Cookie()] = None,
    ) -> Overview:
        user = await auth.authenticate(access_token)
        result = await service.overview(
            user, f"Bearer {access_token}", project_id, environment_id, start, end
        )
        return Overview.model_validate(result, from_attributes=True)

    @router.post("/incidents", status_code=status.HTTP_201_CREATED)
    async def create(
        body: IncidentCreate,
        user: BrowserPrincipal,
        service: FromDishka[IncidentService],
        access_token: Annotated[str | None, Cookie()] = None,
        idempotency_key: Annotated[
            str | None, Header(alias="Idempotency-Key", min_length=16, max_length=128)
        ] = None,
    ) -> IncidentView:
        result = await service.create(
            user, CreateIncidentDTO(**body.model_dump()), f"Bearer {access_token}", idempotency_key
        )
        return IncidentView.model_validate(result)

    @router.get("/incidents")
    async def list_incidents(
        project_id: UUID,
        user: BrowserPrincipal,
        service: FromDishka[IncidentService],
        limit: Annotated[int, Query(ge=1, le=100)] = 50,
        cursor: str | None = None,
        status_filter: Annotated[str | None, Query(alias="status")] = None,
        environment_id: UUID | None = None,
        service_id: UUID | None = None,
        severity: str | None = None,
        search: str | None = None,
        from_time: Annotated[datetime | None, Query(alias="from")] = None,
        to_time: Annotated[datetime | None, Query(alias="to")] = None,
        sort: str = "detected_at_desc",
    ) -> IncidentPage:
        page = await service.list(
            user,
            project_id,
            limit=limit,
            cursor=cursor,
            status=status_filter,
            environment_id=environment_id,
            service_id=service_id,
            severity=severity,
            search=search,
            from_time=from_time,
            to_time=to_time,
            sort=sort,
        )
        return IncidentPage(
            items=[IncidentView.model_validate(item) for item in page.items],
            next_cursor=page.next_cursor,
        )

    @router.get("/incidents/{incident_id}")
    async def get(
        incident_id: UUID, user: BrowserPrincipal, service: FromDishka[IncidentService]
    ) -> IncidentView:
        return IncidentView.model_validate(await service.get(user, incident_id))

    @router.patch("/incidents/{incident_id}")
    async def patch(
        incident_id: UUID,
        body: IncidentPatch,
        user: BrowserPrincipal,
        service: FromDishka[IncidentService],
        if_match: Annotated[str, Header(alias="If-Match")],
        access_token: Annotated[str | None, Cookie()] = None,
    ) -> IncidentView:
        try:
            version = int(if_match.strip('"'))
        except ValueError as exc:
            raise InvalidRequestError("Неверный If-Match") from exc
        patch = cast(IncidentPatchDTO, body.model_dump(exclude_unset=True))
        result = await service.patch(user, incident_id, patch, version, f"Bearer {access_token}")
        return IncidentView.model_validate(result)

    @router.patch("/incidents/{incident_id}/status")
    async def change_status(
        incident_id: UUID,
        body: IncidentStatusChange,
        user: BrowserPrincipal,
        service: FromDishka[IncidentService],
        idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
    ) -> IncidentView:
        result = await service.change_status(
            user, incident_id, ChangeIncidentStatusDTO(body.status, body.comment), idempotency_key
        )
        return IncidentView.model_validate(result)

    @router.get(
        "/incidents/{incident_id}/timeline",
        description=(
            "project.read: технические вехи с фиксированными заголовками, без текстов "
            "Review/AI и диагностических ссылок; с report.read — полный timeline. "
            "Фильтр применяется до пагинации."
        ),
        openapi_extra={
            "x-required-permissions": ["project.read"],
            "x-optional-permissions": ["report.read"],
        },
    )
    async def timeline(
        incident_id: UUID,
        user: BrowserPrincipal,
        service: FromDishka[IncidentService],
        limit: Annotated[int, Query(ge=1, le=100)] = 50,
        cursor: str | None = None,
    ) -> TimelinePage:
        page = await service.timeline(user, incident_id, limit=limit, cursor=cursor)
        return TimelinePage(
            items=[TimelineView.model_validate(item) for item in page.items],
            next_cursor=page.next_cursor,
        )

    @router.post("/incidents/{incident_id}/reviews", status_code=status.HTTP_201_CREATED)
    async def add_review(
        incident_id: UUID,
        body: ReviewCreate,
        user: BrowserPrincipal,
        service: FromDishka[IncidentService],
        idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
    ) -> ReviewView:
        result = await service.add_review(
            user, incident_id, CreateReviewDTO(**body.model_dump()), idempotency_key
        )
        return ReviewView.model_validate(result)

    @router.get(
        "/incidents/{incident_id}/reviews",
        openapi_extra={"x-required-permissions": ["report.read"]},
    )
    async def reviews(
        incident_id: UUID,
        user: BrowserPrincipal,
        service: FromDishka[IncidentService],
        limit: Annotated[int, Query(ge=1, le=100)] = 50,
        cursor: str | None = None,
    ) -> ReviewPage:
        page = await service.reviews(user, incident_id, limit=limit, cursor=cursor)
        return ReviewPage(
            items=[ReviewView.model_validate(item) for item in page.items],
            next_cursor=page.next_cursor,
        )

    return router


def _build_internal_router() -> APIRouter:
    router = APIRouter(prefix="/internal/v1", tags=["incidents"], route_class=DishkaRoute)

    @router.get(
        "/projects/{project_id}/reviews/{review_id}",
        status_code=status.HTTP_204_NO_CONTENT,
        openapi_extra={"x-required-permissions": ["review.write"]},
    )
    async def require_review(
        project_id: UUID,
        review_id: UUID,
        auth: FromDishka[BrowserAuth],
        service: FromDishka[IncidentService],
        bearer: Annotated[
            HTTPAuthorizationCredentials | None, Depends(HTTPBearer(auto_error=False))
        ],
    ) -> Response:
        user = await auth.authenticate(bearer.credentials if bearer else None)
        await service.require_review(user, project_id, review_id)
        return Response(status_code=status.HTTP_204_NO_CONTENT)

    return router


router = _build_router()
internal_router = _build_internal_router()
