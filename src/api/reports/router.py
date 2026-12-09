from typing import Annotated
from uuid import UUID

from dishka.integrations.fastapi import DishkaRoute, FromDishka
from fastapi import APIRouter, Header, Query

from src.api.auth import BrowserPrincipal, ReportAuth
from src.api.reports.dto import InternalReportDTO, JsonObject, ReportAlertDTO, ReportPageDTO
from src.api.reports.service import ReportService


def _build_public_router() -> APIRouter:
    router = APIRouter(prefix="/api/v1", tags=["reports"], route_class=DishkaRoute)

    @router.get("/investigations/{investigation_id}/report")
    async def report(
        investigation_id: UUID, user: BrowserPrincipal, service: FromDishka[ReportService]
    ) -> JsonObject:
        return await service.report(user, investigation_id)

    @router.get(
        "/investigations/{investigation_id}/events",
        openapi_extra={"x-required-permissions": ["report.read"]},
    )
    async def events(
        investigation_id: UUID,
        user: BrowserPrincipal,
        service: FromDishka[ReportService],
        after_sequence: Annotated[int, Query(ge=0)] = 0,
        limit: Annotated[int, Query(ge=1, le=100)] = 50,
    ) -> ReportPageDTO[JsonObject]:
        return await service.events(
            user, investigation_id, after_sequence=after_sequence, limit=limit
        )

    @router.get("/investigations/{investigation_id}/hypotheses")
    async def hypotheses(
        investigation_id: UUID, user: BrowserPrincipal, service: FromDishka[ReportService]
    ) -> ReportPageDTO[JsonObject]:
        return await service.hypotheses(user, investigation_id)

    @router.get("/investigations/{investigation_id}/evidence")
    async def evidence(
        investigation_id: UUID,
        user: BrowserPrincipal,
        service: FromDishka[ReportService],
        limit: Annotated[int, Query(ge=1, le=100)] = 50,
        cursor: str | None = None,
    ) -> ReportPageDTO[JsonObject]:
        return await service.evidence(user, investigation_id, limit, cursor)

    @router.get("/evidence/{evidence_id}")
    async def evidence_item(
        evidence_id: UUID, user: BrowserPrincipal, service: FromDishka[ReportService]
    ) -> JsonObject:
        return await service.evidence_item(user, evidence_id)

    @router.get("/incidents/{incident_id}/alerts")
    async def alerts(
        incident_id: UUID,
        user: BrowserPrincipal,
        service: FromDishka[ReportService],
        limit: Annotated[int, Query(ge=1, le=100)] = 50,
        cursor: str | None = None,
    ) -> ReportPageDTO[ReportAlertDTO]:
        return await service.alerts(user, incident_id, limit, cursor)

    return router


def _build_internal_router() -> APIRouter:
    router = APIRouter(prefix="/internal/v1", tags=["internal reports"], route_class=DishkaRoute)

    @router.get("/investigations/{investigation_id}/report")
    async def report(
        investigation_id: UUID,
        service: FromDishka[ReportService],
        auth: FromDishka[ReportAuth],
        authorization: Annotated[str | None, Header()] = None,
    ) -> InternalReportDTO:
        await auth.verifier.verify(authorization, "incidents.reports.read")
        return await service.internal_report(investigation_id)

    return router


public_router = _build_public_router()
internal_router = _build_internal_router()
