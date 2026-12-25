import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager

import aio_pika
import uvicorn
from aiip_kit.outbox.relay import OutboxRelay
from dishka import AsyncContainer, make_async_container
from dishka.integrations.fastapi import setup_dishka
from fastapi import FastAPI

from src.api import internal_router, router
from src.api.errors import register_error_handlers
from src.api.health import router as health_router
from src.api.middleware import MetricsMiddleware, OriginMiddleware, RequestIdMiddleware
from src.core.config import cfg
from src.core.di import IncidentsProvider, Resources
from src.core.lifecycle.workers import BackgroundWorkers
from src.worker.alerts.consumer import start_alert_consumer
from src.worker.dispatch import run_dispatch
from src.worker.project_events import start_project_consumer

container = make_async_container(IncidentsProvider())


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    container: AsyncContainer = app.state.dishka_container
    stop = asyncio.Event()
    workers = BackgroundWorkers(stop)
    async with AsyncExitStack() as cleanup:
        cleanup.push_async_callback(container.close)
        await container.get(Resources)
        cfg.check_required()

        connection = await aio_pika.connect_robust(cfg.rabbitmq.url)
        cleanup.push_async_callback(connection.close)
        channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
        await start_alert_consumer(channel, container)
        await start_project_consumer(channel, container)

        cleanup.push_async_callback(workers.close)
        app.state.workers = workers
        relay = await container.get(OutboxRelay)
        dispatch = asyncio.Event()
        workers.start(
            "outbox",
            relay.run(stop, cfg.database.async_database_url, channels={"dispatch": dispatch}),
        )
        workers.start("dispatch", run_dispatch(container, stop, dispatch))
        app.state.workers_started = True
        logging.getLogger("uvicorn.error").info("AIIP incidents %s", cfg.service.version)
        try:
            yield
        finally:
            app.state.workers_started = False


app = FastAPI(title="AIIP incidents", version=cfg.service.version, lifespan=lifespan)
app.state.workers_started = False
setup_dishka(container, app)
app.add_middleware(OriginMiddleware, allowed_origins=cfg.service.allowed_origins)
app.add_middleware(MetricsMiddleware)
app.add_middleware(RequestIdMiddleware)
app.include_router(router)
app.include_router(internal_router)
app.include_router(health_router)
register_error_handlers(app)


def main() -> None:
    uvicorn.run(
        "src.main:app",
        lifespan="on",
        host=cfg.service.bind_host,
        port=cfg.service.port,
        workers=1,
    )


if __name__ == "__main__":
    main()
