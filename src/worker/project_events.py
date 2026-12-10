from aiip_kit.errors import DependencyUnavailableError, TransientError
from aiip_kit.messaging.consumer import Binding, Consumer, QueueSpec
from aiip_kit.messaging.message import MessageV1
from aiip_kit.messaging.topology import events_exchange
from aio_pika.abc import AbstractChannel
from dishka import AsyncContainer
from sqlalchemy.exc import SQLAlchemyError

from src.worker.cleanup import CleanupWorker
from src.worker.config import ConfigWorker


async def start_project_consumer(channel: AbstractChannel, container: AsyncContainer) -> None:
    async def handle(message: MessageV1, attempt: int) -> None:
        async with container() as scope:
            match message.type:
                case "config.changed":
                    worker = await scope.get(ConfigWorker)
                    await worker.handle(message, attempt)
                case "project.deleting":
                    cleanup = await scope.get(CleanupWorker)
                    await cleanup.handle(message, attempt)
                case _:
                    raise ValueError("Unknown project event")

    await Consumer(
        channel,
        QueueSpec(
            name="incidents.projects-events",
            bindings=[
                Binding(events_exchange("projects"), "topic", "config.changed"),
                Binding(events_exchange("projects"), "topic", "project.deleting"),
            ],
            transient=(TransientError, DependencyUnavailableError, SQLAlchemyError),
        ),
        handle,
    ).start()
