from aiip_kit.errors import DependencyUnavailableError, TransientError
from aiip_kit.messaging.consumer import Binding, Consumer, QueueSpec
from aiip_kit.messaging.message import MessageV1
from aiip_kit.messaging.topology import events_exchange
from aio_pika.abc import AbstractChannel
from sqlalchemy.exc import SQLAlchemyError

from src.worker.cleanup import CleanupWorker
from src.worker.config import ConfigWorker


async def start_project_consumer(
    channel: AbstractChannel, config: ConfigWorker, cleanup: CleanupWorker
) -> None:
    async def handle(message: MessageV1, attempt: int) -> None:
        match message.type:
            case "config.changed":
                await config.handle(message, attempt)
            case "project.deleting":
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
