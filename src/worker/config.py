from aiip_kit.messaging.message import MessageV1
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.db.models import ProjectConfig
from src.core.db.uow import UnitOfWork
from src.core.projects.config import ConfigSource


class ConfigWorker:
    def __init__(self, sessions: async_sessionmaker[AsyncSession], source: ConfigSource) -> None:
        self._sessions = sessions
        self._source = source

    async def handle(self, message: MessageV1, attempt: int) -> None:
        if message.type != "config.changed" or message.project_id is None:
            raise ValueError("Неизвестное событие")
        version = int(message.data.get("version", message.data.get("config_version", 0)))
        if version < 1:
            raise ValueError("В сообщении нет версии конфигурации")
        snapshot = await self._source.fetch(message.project_id, version)
        async with self._sessions.begin() as session:
            uow = UnitOfWork(session)
            if not await uow.accept_message("config.changed", message):
                return
            if not await uow.tombstones.active_locked(message.project_id):
                return
            row = await uow.configs.get(message.project_id, version)
            if row is None:
                uow.configs.add(
                    ProjectConfig(project_id=message.project_id, version=version, snapshot=snapshot)
                )
            elif row.snapshot != snapshot:
                raise ValueError("Версия конфигурации изменена задним числом")
