from fastapi import APIRouter

from src.api.ai_callbacks.router import router as ai_router
from src.api.error_schemas import ValidationProblem
from src.api.incidents.router import internal_router as internal_incidents_router
from src.api.incidents.router import router as incidents_router
from src.api.investigations.router import router as investigations_router
from src.api.receipts.router import router as receipts_router
from src.api.reports.router import internal_router as internal_reports_router
from src.api.reports.router import public_router as public_reports_router

router = APIRouter(
    responses={422: {"model": ValidationProblem, "description": "Некорректный запрос"}}
)
router.include_router(incidents_router)
router.include_router(investigations_router)
router.include_router(receipts_router)
router.include_router(public_reports_router)

internal_router = APIRouter(
    responses={422: {"model": ValidationProblem, "description": "Некорректный запрос"}}
)
internal_router.include_router(ai_router)
internal_router.include_router(internal_incidents_router)
internal_router.include_router(internal_reports_router)
