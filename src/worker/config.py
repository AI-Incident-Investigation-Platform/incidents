from aiip_kit.messaging.message import MessageV1

from src.core.db.models import ProjectConfig
from src.core.db.uow import UnitOfWork
from src.core.projects.config import ConfigSource


class ConfigWorker:
    def __init__(self, uow: UnitOfWork, source: ConfigSource) -> None:
        self.uow = uow
        self._source = source

    async def handle(self, message: MessageV1, attempt: int) -> None:
        if message.type != "config.changed" or message.project_id is None:
            raise ValueError("Неизвестное событие")
        version = int(message.data.get("version", message.data.get("config_version", 0)))
        if version < 1:
            raise ValueError("В сообщении нет версии конфигурации")
        snapshot = await self._source.fetch(message.project_id, version)
        if not await self.uow.accept_message("config.changed", message):
            await self.uow.commit()
            return
        if not await self.uow.tombstones.active_locked(message.project_id):
            await self.uow.commit()
            return
        row = await self.uow.configs.get(message.project_id, version)
        if row is None:
            self.uow.configs.add(
                ProjectConfig(project_id=message.project_id, version=version, snapshot=snapshot)
            )
        elif row.snapshot != snapshot:
            raise ValueError("Версия конфигурации изменена задним числом")
        await self.uow.commit()
