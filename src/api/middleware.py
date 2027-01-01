import asyncio
import logging
from time import perf_counter
from uuid import uuid4

from fastapi import Request
from fastapi.responses import JSONResponse
from starlette.datastructures import Headers, MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from src.core.metrics import HTTP_ACTIVE, HTTP_DURATION, HTTP_REQUESTS

REQUEST_ID_HEADER = "x-request-id"
log = logging.getLogger(__name__)


def problem(
    request: Request,
    status: int,
    code: str,
    message: str | None = None,
    details: dict | None = None,
) -> JSONResponse:
    """Единый конверт ошибок контракта Problem: code, message, request_id, details."""
    identifier = request.state.request_id
    error: dict = {
        "code": code,
        "message": message if message else DEFAULT_MESSAGES.get(code, "Ошибка запроса"),
        "request_id": identifier,
    }
    if details is not None:
        error["details"] = details
    return JSONResponse(
        {"error": error}, status_code=status, headers={REQUEST_ID_HEADER: identifier}
    )


DEFAULT_MESSAGES: dict[str, str] = {
    "not_found": "Объект не найден",
    "incident.conflict": "Конфликт выполнения запроса",
    "incident.stale": "Версия инцидента устарела",
    "invalid_request": "Некорректный запрос",
    "unauthenticated": "Требуется вход",
    "permission_denied": "Недостаточно прав",
    "dependency_unavailable": "Смежный сервис недоступен",
    "internal_error": "Внутренняя ошибка",
    "security.origin_forbidden": "Запрещённый Origin",
}


class RequestIdMiddleware:
    """Сквозной идентификатор запроса: входящий X-Request-ID или новый UUID."""

    def __init__(self, app: ASGIApp) -> None:
        self._app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return
        identifier = Headers(scope=scope).get(REQUEST_ID_HEADER) or uuid4().hex
        # Обработчик 500 работает за пределами middleware, но получает тот же scope.
        scope.setdefault("state", {})["request_id"] = identifier

        async def send_wrapper(message: Message) -> None:
            if message["type"] == "http.response.start":
                MutableHeaders(scope=message)[REQUEST_ID_HEADER] = identifier
            await send(message)

        await self._app(scope, receive, send_wrapper)


class MetricsMiddleware:
    """Учитывает запросы по шаблону маршрута без параметров пользователя."""

    def __init__(self, app: ASGIApp) -> None:
        self._app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["path"] in {"/health", "/ready", "/metrics"}:
            await self._app(scope, receive, send)
            return
        method = scope["method"]
        if method not in {"GET", "POST", "PUT", "DELETE", "PATCH", "OPTIONS", "HEAD"}:
            method = "OTHER"
        active = HTTP_ACTIVE.labels(method)
        status: int | None = None
        missing_status = "500"
        started = perf_counter()

        async def observe(message: Message) -> None:
            nonlocal status
            await send(message)
            if message["type"] == "http.response.start":
                status = message["status"]

        active.inc()
        try:
            await self._app(scope, receive, observe)
        except asyncio.CancelledError:
            missing_status = "cancelled"
            log.warning(
                "HTTP-запрос отменён, отправленный статус: %s",
                status,
                extra={
                    "event": "http.cancelled",
                    "request_id": scope.get("state", {}).get("request_id"),
                    "status_code": status,
                },
            )
            raise
        except Exception:
            scope.setdefault("state", {})["sent_status"] = status
            raise
        finally:
            active.dec()
            path = getattr(scope.get("route"), "path", None) or "unmatched"
            label = str(status) if status is not None else missing_status
            HTTP_REQUESTS.labels(method, path, label).inc()
            HTTP_DURATION.labels(method, path).observe(perf_counter() - started)


class OriginMiddleware:
    """Изменяющие запросы публичного API принимаются только с разрешённых Origin."""

    def __init__(self, app: ASGIApp, allowed_origins: tuple[str, ...]) -> None:
        self._app = app
        self._allowed_origins = allowed_origins

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if (
            scope["type"] == "http"
            and scope["method"] in {"POST", "PUT", "PATCH", "DELETE"}
            and scope["path"].startswith("/api/v1/")
            and Headers(scope=scope).get("origin") not in self._allowed_origins
        ):
            response = problem(
                Request(scope),
                403,
                "security.origin_forbidden",
                "Запрещённый Origin",
            )
            await response(scope, receive, send)
            return
        await self._app(scope, receive, send)
