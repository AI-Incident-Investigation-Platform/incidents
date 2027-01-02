import logging

from aiip_kit.errors import (
    DependencyUnavailableError,
    NotAuthenticatedError,
    PermissionDeniedError,
    ProjectNotFoundError,
)
from aiip_kit.rate_limit import BudgetError
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from sqlalchemy.exc import DBAPIError, SQLAlchemyError
from sqlalchemy.exc import TimeoutError as PoolTimeout

from src.api.error_schemas import ErrorDetail, ValidationDetails
from src.api.middleware import problem
from src.core.errors import DomainConflict, DomainNotFound, InvalidRequestError, StaleIncident

log = logging.getLogger(__name__)


def register_error_handlers(app: FastAPI) -> None:
    """Единая обработка ошибок HTTP API: контракт Problem без секретов."""

    @app.exception_handler(BudgetError)
    async def budget(request: Request, exc: BudgetError) -> JSONResponse:
        return JSONResponse(exc.body(request.state.request_id), exc.status, exc.headers)

    @app.exception_handler(DomainNotFound)
    @app.exception_handler(ProjectNotFoundError)
    async def not_found(request: Request, exc: Exception) -> JSONResponse:
        return problem(request, 404, "not_found", "Объект не найден")

    @app.exception_handler(DomainConflict)
    async def conflict(request: Request, exc: Exception) -> JSONResponse:
        return problem(request, 409, "incident.conflict", str(exc) or "Конфликт идемпотентности")

    @app.exception_handler(StaleIncident)
    async def stale(request: Request, exc: Exception) -> JSONResponse:
        return problem(request, 412, "incident.stale", "Версия инцидента устарела")

    @app.exception_handler(RequestValidationError)
    async def validation(request: Request, exc: RequestValidationError) -> JSONResponse:
        details = ValidationDetails(
            errors=[
                ErrorDetail(field=".".join(map(str, error["loc"])), message=error["msg"])
                for error in exc.errors()[:10]
            ]
        )
        return problem(request, 422, "invalid_request", "Некорректный запрос", details.model_dump())

    @app.exception_handler(InvalidRequestError)
    async def invalid(request: Request, exc: InvalidRequestError) -> JSONResponse:
        return problem(request, 422, "invalid_request", str(exc))

    @app.exception_handler(NotAuthenticatedError)
    async def unauthenticated(request: Request, exc: Exception) -> JSONResponse:
        return problem(request, 401, "unauthenticated", "Требуется вход")

    @app.exception_handler(PermissionDeniedError)
    async def forbidden(request: Request, exc: Exception) -> JSONResponse:
        return problem(request, 403, "permission_denied", "Недостаточно прав")

    @app.exception_handler(DependencyUnavailableError)
    async def unavailable(request: Request, exc: DependencyUnavailableError) -> JSONResponse:
        log.warning("Недоступна зависимость: %s", exc.dependency)
        return problem(request, 503, "dependency_unavailable", "Смежный сервис недоступен")

    @app.exception_handler(SQLAlchemyError)
    async def database(request: Request, exc: SQLAlchemyError) -> JSONResponse:
        log.error(
            "Ошибка базы данных: %s",
            type(exc).__name__,
            extra={
                "event": "http.database_error",
                "request_id": request.state.request_id,
                "error_type": type(exc).__name__,
            },
        )
        # 55P03 бывает и при явном NOWAIT. У ошибки COMMIT нет SQL-оператора.
        if isinstance(exc, PoolTimeout) or (
            isinstance(exc, DBAPIError)
            and getattr(exc.orig, "sqlstate", None) == "55P03"
            and not exc.connection_invalidated
            and exc.statement is not None
            and "NOWAIT" not in exc.statement.upper()
        ):
            return problem(request, 503, "dependency_unavailable", "База данных занята")
        return problem(request, 500, "internal_error", "Внутренняя ошибка")

    @app.exception_handler(Exception)
    async def unexpected(request: Request, exc: Exception) -> JSONResponse:
        status = getattr(request.state, "sent_status", None)
        log.error(
            "HTTP-запрос прерван: %s, отправленный статус: %s",
            type(exc).__name__,
            status,
            extra={
                "event": "http.unexpected",
                "request_id": request.state.request_id,
                "status_code": status or 500,
            },
        )
        return problem(request, 500, "internal_error", "Внутренняя ошибка")
