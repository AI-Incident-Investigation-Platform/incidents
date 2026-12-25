from aiip_kit.errors import InboxConflictError
from aiip_kit.messaging.message import Actor, MessageV1
from aiip_kit.messaging.topology import Destination

from src.core.db.repositories.cleanup import TABLE_FILTERS
from src.core.db.uow import UnitOfWork


class CleanupWorker:
    def __init__(self, uow: UnitOfWork) -> None:
        self.uow = uow

    async def handle(self, message: MessageV1, attempt: int) -> None:
        if message.type != "project.deleting" or message.project_id is None:
            raise ValueError("Неизвестное событие")
        if message.lifecycle_version is None:
            raise ValueError("Нет версии жизненного цикла проекта")
        participants = message.data.get("participants")
        if isinstance(participants, list) and "incidents" not in participants:
            return
        project_id = message.project_id
        stored_hash = await self.uow.processed_message_hash("project.deleting", message)
        if stored_hash is not None:
            if stored_hash != message.payload_hash():
                raise InboxConflictError("project.deleting: message_id with different payload")
            await self.uow.commit()
            return
        # Резервирование не означает завершение: после сбоя тот же payload
        # продолжит порции, а другое тело не сможет оставить свой tombstone.
        await self.uow.accept_message("project.deleting.reservation", message)
        await self.uow.cleanup.mark_deleting(project_id, message.lifecycle_version)
        await self.uow.commit()
        for table, predicate in TABLE_FILTERS:
            while True:
                deleted = await self.uow.cleanup.delete_batch(table, predicate, project_id)
                await self.uow.commit()
                if deleted == 0:
                    break
        if not await self.uow.accept_message("project.deleting", message):
            await self.uow.commit()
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
        await self.uow.enqueue(
            completed,
            Destination.command("projects", "cleanup.completed"),
        )
        await self.uow.commit()
