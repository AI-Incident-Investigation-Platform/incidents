"""Служебные маршруты: ответ процесса и готовность принимать запросы."""

from aiip_kit.errors import DependencyUnavailableError
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeout
from sqlalchemy import text

from src.core.di import Resources

router = APIRouter(tags=["health"])


@router.get("/metrics", include_in_schema=False)
async def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@router.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/ready")
async def ready(request: Request) -> JSONResponse:
    state = request.app.state
    if not state.workers_started or state.workers.failed.is_set():
        return JSONResponse({"status": "unavailable"}, status_code=503)
    resources: Resources = await state.dishka_container.get(Resources)
    async with resources.engine.connect() as connection:
        await connection.execute(text("SELECT 1"))
    try:
        if not await resources.redis.ping():
            raise DependencyUnavailableError("Dragonfly")
    except (RedisConnectionError, RedisTimeout) as exc:
        raise DependencyUnavailableError("Dragonfly") from exc
    return JSONResponse({"status": "ok"})
