import asyncio
from typing import Any

from aiip_kit.errors import DependencyUnavailableError
from sqlalchemy.engine import Dialect
from sqlalchemy.engine.interfaces import DBAPIConnection
from sqlalchemy.exc import DisconnectionError
from sqlalchemy.pool import ConnectionPoolEntry, PoolProxiedConnection


class PostgresConnectionRefused(DependencyUnavailableError):
    """PostgreSQL отклонил новое соединение до выполнения SQL."""


def check_connection(
    _: DBAPIConnection, record: ConnectionPoolEntry, proxy: PoolProxiedConnection
) -> None:
    """Пул заменит закрытое соединение до выдачи, пока SQL ещё не выполнялся."""
    connection = record.driver_connection
    if connection is not None and connection.is_closed():
        raise DisconnectionError


class _ConnectLoop:
    """Сохраняет ошибки отдельных адресов только при открытии соединения asyncpg."""

    def __init__(self, loop: asyncio.BaseEventLoop) -> None:
        self._loop = loop
        self.opening = True

    def __getattr__(self, name: str) -> object:
        return getattr(self._loop, name)

    async def create_connection(self, *args: Any, **kwargs: Any) -> tuple[asyncio.Transport, Any]:
        if not self.opening:
            return await self._loop.create_connection(*args, **kwargs)
        try:
            return await self._loop.create_connection(*args, **kwargs, all_errors=True)
        except ExceptionGroup as group:
            if len(group.exceptions) == 1:
                raise group.exceptions[0] from None
            if all(isinstance(error, ConnectionRefusedError) for error in group.exceptions):
                raise ConnectionRefusedError from group
            raise


def connect(
    dialect: Dialect,
    _: ConnectionPoolEntry,
    args: tuple[object, ...],
    params: dict[str, object],
) -> DBAPIConnection:
    loop = asyncio.get_running_loop()
    adapter = _ConnectLoop(loop) if isinstance(loop, asyncio.BaseEventLoop) else None
    if adapter is not None:
        params = {**params, "loop": adapter}
    try:
        return dialect.connect(*args, **params)
    except ConnectionRefusedError as exc:
        raise PostgresConnectionRefused("postgres") from exc
    finally:
        if adapter is not None:
            adapter.opening = False
