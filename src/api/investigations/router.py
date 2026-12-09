from typing import Annotated
from uuid import UUID

from dishka.integrations.fastapi import DishkaRoute, FromDishka
from fastapi import APIRouter, Header, Query, status

from src.api.auth import BrowserPrincipal
from src.api.investigations.schemas import (
    CancelAck,
    InvestigationCreate,
    InvestigationsPage,
    InvestigationView,
)
from src.api.investigations.service import InvestigationService


def _build_router() -> APIRouter:
    router = APIRouter(prefix="/api/v1", tags=["investigations"], route_class=DishkaRoute)

    @router.post("/incidents/{incident_id}/investigations", status_code=status.HTTP_202_ACCEPTED)
    async def start(
        incident_id: UUID,
        body: InvestigationCreate,
        user: BrowserPrincipal,
        service: FromDishka[InvestigationService],
        idempotency_key: Annotated[str, Header(alias="Idempotency-Key")],
    ) -> InvestigationView:
        result = await service.start(user, incident_id, body.context_note, idempotency_key)
        return InvestigationView.model_validate(result, from_attributes=True)

    @router.get("/incidents/{incident_id}/investigations")
    async def list_for_incident(
        incident_id: UUID, user: BrowserPrincipal, service: FromDishka[InvestigationService]
    ) -> InvestigationsPage:
        return InvestigationsPage.model_validate(
            await service.list_for_incident(user, incident_id), from_attributes=True
        )

    @router.get("/investigations")
    async def list_for_project(
        project_id: UUID,
        user: BrowserPrincipal,
        service: FromDishka[InvestigationService],
        status_filter: Annotated[str | None, Query(alias="status")] = None,
        cursor: str | None = None,
        limit: Annotated[int, Query(ge=1, le=100)] = 50,
    ) -> InvestigationsPage:
        result = await service.list_for_project(
            user, project_id, status=status_filter, cursor=cursor, limit=limit
        )
        return InvestigationsPage.model_validate(result, from_attributes=True)

    @router.get("/investigations/{investigation_id}")
    async def get(
        investigation_id: UUID, user: BrowserPrincipal, service: FromDishka[InvestigationService]
    ) -> InvestigationView:
        return InvestigationView.model_validate(
            await service.get(user, investigation_id), from_attributes=True
        )

    @router.post("/investigations/{investigation_id}/cancel", status_code=202)
    async def cancel(
        investigation_id: UUID, user: BrowserPrincipal, service: FromDishka[InvestigationService]
    ) -> CancelAck:
        return CancelAck.model_validate(
            await service.cancel(user, investigation_id), from_attributes=True
        )

    @router.post("/investigations/{investigation_id}/retry", status_code=202)
    async def retry(
        investigation_id: UUID,
        user: BrowserPrincipal,
        service: FromDishka[InvestigationService],
        idempotency_key: Annotated[str, Header(alias="Idempotency-Key")],
    ) -> InvestigationView:
        return InvestigationView.model_validate(
            await service.retry(user, investigation_id, idempotency_key), from_attributes=True
        )

    return router


router = _build_router()
