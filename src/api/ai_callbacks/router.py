from typing import Annotated
from uuid import UUID

from aiip_kit.errors import PermissionDeniedError
from dishka.integrations.fastapi import DishkaRoute, FromDishka
from fastapi import APIRouter, Header, status

from src.api.ai_callbacks.schemas import (
    CallbackAck,
    IncidentContext,
)
from src.api.auth import CallbackAuth
from src.core.ai.callbacks import CallbackService
from src.core.ai.schemas import AIResultIn, InvestigationEventIn


async def _verify_ai(auth: CallbackAuth, authorization: str | None, scope: str) -> None:
    identity = await auth.verifier.verify(authorization, scope)
    if identity.service != "ai-backend":
        raise PermissionDeniedError(scope)


def _build_router() -> APIRouter:
    router = APIRouter(prefix="/internal/v1/ai", tags=["AI callbacks"], route_class=DishkaRoute)

    @router.get("/incidents/{incident_id}/context", response_model_exclude_none=True)
    async def context(
        incident_id: UUID,
        service: FromDishka[CallbackService],
        auth: FromDishka[CallbackAuth],
        authorization: Annotated[str | None, Header()] = None,
    ) -> IncidentContext:
        await _verify_ai(auth, authorization, "incidents.ai.context")
        return IncidentContext.model_validate(
            await service.context(incident_id), from_attributes=True
        )

    @router.post("/events", status_code=status.HTTP_202_ACCEPTED)
    async def event(
        body: InvestigationEventIn,
        service: FromDishka[CallbackService],
        auth: FromDishka[CallbackAuth],
        authorization: Annotated[str | None, Header()] = None,
    ) -> CallbackAck:
        await _verify_ai(auth, authorization, "incidents.ai.events")
        return CallbackAck.model_validate(await service.event(body.to_dto()), from_attributes=True)

    @router.post("/results", status_code=status.HTTP_202_ACCEPTED)
    async def result(
        body: AIResultIn,
        service: FromDishka[CallbackService],
        auth: FromDishka[CallbackAuth],
        authorization: Annotated[str | None, Header()] = None,
    ) -> CallbackAck:
        await _verify_ai(auth, authorization, "incidents.ai.results")
        return CallbackAck.model_validate(await service.result(body.to_dto()), from_attributes=True)

    return router


router = _build_router()
