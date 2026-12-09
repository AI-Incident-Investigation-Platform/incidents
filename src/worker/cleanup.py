from aiip_kit.errors import InboxConflictError
from aiip_kit.messaging.message import Actor, MessageV1
from aiip_kit.messaging.topology import Destination
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from src.core.db.repositories.cleanup import TABLE_FILTERS
from src.core.db.uow import UnitOfWork


class CleanupWorker:
    def __init__(self, sessions: async_sessionmaker[AsyncSession]) -> None:
        self._sessions = sessions

    async def handle(self, message: MessageV1, attempt: int) -> None:
        if message.type != "project.deleting" or message.project_id is None:
            raise ValueError("Неизвестное событие")
        if message.lifecycle_version is None:
            raise ValueError("Нет версии жизненного цикла проекта")
        project_id = message.project_id
        async with self._sessions.begin() as session:
            uow = UnitOfWork(session)
            stored_hash = await uow.processed_message_hash("project.deleting", message)
            if stored_hash is not None:
                if stored_hash != message.payload_hash():
                    raise InboxConflictError("project.deleting: message_id with different payload")
                return
            # Резервирование не означает завершение: после сбоя тот же payload
            # продолжит порции, а другое тело не сможет оставить свой tombstone.
            await uow.accept_message("project.deleting.reservation", message)
            await uow.cleanup.mark_deleting(project_id, message.lifecycle_version)
        for table, predicate in TABLE_FILTERS:
            while True:
                async with self._sessions.begin() as session:
                    uow = UnitOfWork(session)
                    deleted = await uow.cleanup.delete_batch(table, predicate, project_id)
                if deleted == 0:
                    break
        async with self._sessions.begin() as session:
            uow = UnitOfWork(session)
            if not await uow.accept_message("project.deleting", message):
                return
            completed = MessageV1.command(
                "cleanup.completed",
                "incidents",
                {
                    "project_id": str(project_id),
                    "lifecycle_version": message.lifecycle_version,
                    "participant": "incidents",
                },
                project_id=project_id,
                lifecycle_version=message.lifecycle_version,
                actor=Actor(kind="service", id="incidents"),
                correlation_id=message.correlation_id or message.message_id,
                causation_id=message.message_id,
            )
            await uow.enqueue(
                completed,
                Destination.command("projects", "cleanup.completed"),
            )
