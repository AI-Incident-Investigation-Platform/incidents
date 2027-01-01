from datetime import datetime
from uuid import UUID

import aio_pika
from aiip_kit.errors import TransientError
from aiip_kit.messaging.consumer import (
    DEAD_TTL_DAYS,
    RETRY_DELAYS_SECONDS,
    Binding,
    Consumer,
    QueueSpec,
    retry_queue,
)
from aiip_kit.messaging.message import MessageV1
from aiip_kit.messaging.topology import commands_exchange
from aio_pika.abc import AbstractChannel, AbstractQueue
from dishka import AsyncContainer
from sqlalchemy.exc import SQLAlchemyError

from src.core.config import cfg
from src.core.db.connection import PostgresConnectionRefused
from src.worker.alerts.rules import parse_alert
from src.worker.alerts.service import AlertCommand, AlertWorker

ALERTS_QUEUE = "incidents.alerts"


async def handle_alert_command(worker: AlertWorker, message: MessageV1, attempt: int) -> None:
    if message.type != "alert.received" or message.project_id is None:
        raise ValueError("Неизвестная команда")
    data = message.data
    await worker.handle(
        AlertCommand(
            project_id=message.project_id,
            alert=parse_alert(message.project_id, data),
            receipt_id=UUID(data["receipt_id"]),
            token_id=UUID(data["token_id"]),
            received_at=datetime.fromisoformat(data["received_at"]),
        ),
        message,
    )


async def start_alert_consumer(
    channel: AbstractChannel, container: AsyncContainer
) -> AbstractQueue:
    async def handle(message: MessageV1, attempt: int) -> None:
        async with container() as scope:
            worker = await scope.get(AlertWorker)
            await handle_alert_command(worker, message, attempt)

    spec = QueueSpec(
        name=ALERTS_QUEUE,
        bindings=[Binding(commands_exchange("incidents"), "direct", "alert.received")],
        max_length=cfg.alert_queue.max_messages,
        max_bytes=cfg.alert_queue.max_bytes,
        prefetch=cfg.alert_queue.prefetch,
        transient=(TransientError, SQLAlchemyError, PostgresConnectionRefused),
    )
    consumer = Consumer(channel, spec, handle)
    await channel.set_qos(prefetch_count=spec.prefetch)
    await channel.declare_queue(
        f"{ALERTS_QUEUE}.dead",
        durable=True,
        arguments={"x-queue-type": "quorum", "x-message-ttl": DEAD_TTL_DAYS * 86_400_000},
    )
    for delay in RETRY_DELAYS_SECONDS:
        await channel.declare_queue(
            retry_queue(ALERTS_QUEUE, delay),
            durable=True,
            arguments={
                "x-queue-type": "quorum",
                "x-message-ttl": delay * 1000,
                "x-dead-letter-exchange": "",
                "x-dead-letter-routing-key": ALERTS_QUEUE,
            },
        )
    queue = await channel.declare_queue(
        ALERTS_QUEUE,
        durable=True,
        arguments={
            "x-queue-type": "quorum",
            "x-max-length": spec.max_length,
            "x-max-length-bytes": spec.max_bytes,
            "x-message-ttl": cfg.alert_queue.message_ttl_ms,
            "x-overflow": "reject-publish",
            "x-dead-letter-exchange": "",
            "x-dead-letter-routing-key": f"{ALERTS_QUEUE}.dead",
            "x-dead-letter-strategy": "at-least-once",
        },
    )
    exchange = await channel.declare_exchange(
        commands_exchange("incidents"), aio_pika.ExchangeType.DIRECT, durable=True
    )
    await queue.bind(exchange, routing_key="alert.received")
    await queue.consume(consumer.handle)
    return queue
