import ast
import asyncio
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from dishka import make_async_container
from httpx import AsyncClient as ASGIClient
from prometheus_client import REGISTRY
from redis.exceptions import TimeoutError as RedisTimeout
from sqlalchemy import create_engine, event
from sqlalchemy.ext.asyncio import AsyncEngine
from starlette.datastructures import State
from starlette.types import Message, Receive, Scope, Send

from src import main as runtime
from src.api.middleware import MetricsMiddleware
from src.core import di
from src.core.config import cfg
from src.core.db.connection import connect as postgres_connect
from src.core.lifecycle.workers import BackgroundWorkers
from src.worker import project_events


@pytest.mark.asyncio
@pytest.mark.case(id="INC-RUN-012")
async def test_ready_recovers_after_ping_timeout(resources: SimpleNamespace) -> None:
    resources.redis.ping.side_effect = [RedisTimeout("diagnostic"), False, True]
    app = runtime.app
    async with (
        app.router.lifespan_context(app),
        ASGIClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client,
    ):
        response = await client.get("/ready")
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "dependency_unavailable"
        assert "diagnostic" not in response.text
        assert (await client.get("/ready")).status_code == 503
        assert (await client.get("/ready")).status_code == 200
        assert resources.redis.ping.await_count == 3
        assert resources.engine.connect.call_count == 3


@pytest.mark.asyncio
@pytest.mark.case(id="INC-RUN-013")
@pytest.mark.parametrize("phase", ["before", "sending", "after"])
async def test_cancelled_request_preserves_sent_status(
    phase: str, caplog: pytest.LogCaptureFixture
) -> None:
    async def cancel(scope: Scope, receive: Receive, send: Send) -> None:
        if phase != "before":
            await send({"type": "http.response.start", "status": 202})
        raise asyncio.CancelledError

    async def transport_app(scope: Scope, receive: Receive, send: Send) -> None:
        async def forward(message: Message) -> None:
            if phase == "sending":
                raise asyncio.CancelledError
            await send(message)

        await MetricsMiddleware(cancel)(scope, receive, forward)

    def count(status: str) -> float:
        labels = {"method": "POST", "path": "unmatched", "status": status}
        return REGISTRY.get_sample_value("http_requests_total", labels) or 0

    label = "202" if phase == "after" else "cancelled"
    before, errors = count(label), count("500")
    transport = httpx.ASGITransport(app=transport_app)
    async with ASGIClient(transport=transport, base_url="http://test") as client:
        with pytest.raises(asyncio.CancelledError):
            await client.post("/operation")
    assert count(label) == before + 1
    assert count("500") == errors
    assert [r.__dict__.get("event") for r in caplog.records] == ["http.cancelled"]
    assert caplog.records[0].__dict__["status_code"] == (202 if phase == "after" else None)


@pytest.mark.asyncio
@pytest.mark.case(id="INC-RUN-011")
async def test_http_metrics_use_route_templates(resources: SimpleNamespace) -> None:
    async with ASGIClient(
        transport=httpx.ASGITransport(app=runtime.app), base_url="http://test"
    ) as client:
        await client.get("/health")
        for value in ("private-id-one", "private-id-two"):
            await client.get(f"/api/v1/incidents/{value}")
        assert (await client.get("/unknown/private-id-three")).status_code == 404
        response = await client.get("/metrics")
    assert response.status_code == 200
    assert "private-id" not in response.text
    assert 'path="/health"' not in response.text and 'path="/metrics"' not in response.text
    assert 'path="unmatched",status="404"' in response.text
    assert (
        'http_request_duration_seconds_count{method="GET",path="/api/v1/incidents/{'
        in response.text
    )
    assert 'http_requests_active{method="GET"} 0.0' in response.text


@pytest.fixture
def resources(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    monkeypatch.setattr(
        runtime.app,
        "state",
        State(
            {
                "dishka_container": make_async_container(di.IncidentsProvider()),
                "workers_started": False,
            }
        ),
    )
    engine = MagicMock(spec=AsyncEngine)
    engine.sync_engine = create_engine("postgresql+asyncpg://")
    engine.dispose = AsyncMock()
    engine.connect.return_value.__aenter__.return_value.execute = AsyncMock()
    http = SimpleNamespace(aclose=AsyncMock())
    redis = SimpleNamespace(
        aclose=AsyncMock(), ping=AsyncMock(), register_script=MagicMock(return_value=AsyncMock())
    )
    publisher = SimpleNamespace(close=AsyncMock())
    connection = SimpleNamespace(close=AsyncMock(), channel=AsyncMock(return_value=MagicMock()))
    connect = AsyncMock(return_value=connection)
    alert = AsyncMock()
    consumer = SimpleNamespace(start=AsyncMock())

    async def work(
        stop: asyncio.Event, listen_dsn: str, *, channels: dict[str, asyncio.Event]
    ) -> None:
        assert listen_dsn == cfg.database.async_database_url
        channels["dispatch"].set()
        await stop.wait()

    relay = SimpleNamespace(run=work)
    monkeypatch.setattr(di, "create_async_engine", lambda *args, **kwargs: engine)
    monkeypatch.setattr(di.httpx, "AsyncClient", lambda *args, **kwargs: http)
    monkeypatch.setattr(di.Redis, "from_url", lambda *args, **kwargs: redis)
    monkeypatch.setattr(di, "AmqpPublisher", lambda *args, **kwargs: publisher)
    monkeypatch.setattr(di, "OutboxRelay", lambda *args, **kwargs: relay)

    async def run_dispatch(_container: object, stop: asyncio.Event, wake: asyncio.Event) -> None:
        await stop.wait()

    monkeypatch.setattr(runtime, "run_dispatch", run_dispatch)
    monkeypatch.setattr(runtime.aio_pika, "connect_robust", connect)
    monkeypatch.setattr(runtime, "start_alert_consumer", alert)
    monkeypatch.setattr(project_events, "Consumer", lambda *args, **kwargs: consumer)
    monkeypatch.setattr(cfg.service, "worker_shutdown_seconds", 0.02)
    monkeypatch.setattr(cfg.service, "worker_cancel_seconds", 0.02)
    return SimpleNamespace(
        engine=engine,
        http=http,
        redis=redis,
        publisher=publisher,
        connection=connection,
        connect=connect,
        alert=alert,
        consumer=consumer,
        relay=relay,
    )


@pytest.mark.asyncio
@pytest.mark.case(id="INC-RUN-001")
@pytest.mark.parametrize("stage", ["config", "connect", "channel", "alert", "project"])
async def test_partial_startup_closes_every_acquired_resource(
    resources: SimpleNamespace, stage: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    if stage == "config":
        monkeypatch.setattr(cfg.auth, "client_secret", "")
    else:
        target = {
            "connect": resources.connect,
            "channel": resources.connection.channel,
            "alert": resources.alert,
            "project": resources.consumer.start,
        }[stage]
        target.side_effect = RuntimeError("Injected startup failure")
    app = runtime.app
    with pytest.raises(
        RuntimeError,
        match="auth.client_secret" if stage == "config" else "Injected startup failure",
    ):
        async with app.router.lifespan_context(app):
            pytest.fail("Startup must fail")
    resources.engine.dispose.assert_awaited_once()
    resources.http.aclose.assert_awaited_once()
    resources.redis.aclose.assert_awaited_once()
    resources.publisher.close.assert_awaited_once()
    if stage in {"config", "connect"}:
        resources.connection.close.assert_not_awaited()
    else:
        resources.connection.close.assert_awaited_once()
    assert not app.state.workers_started


@pytest.mark.asyncio
@pytest.mark.case(id="INC-RUN-010")
async def test_resource_creation_failure_closes_earlier_resources(
    resources: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(di, "AmqpPublisher", MagicMock(side_effect=RuntimeError("Publisher init")))
    app = runtime.app
    with pytest.raises(RuntimeError, match="Publisher init"):
        async with app.router.lifespan_context(app):
            pytest.fail("Startup must fail")
    resources.engine.dispose.assert_awaited_once()
    resources.redis.aclose.assert_awaited_once()
    resources.http.aclose.assert_awaited_once()
    resources.connect.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.case(id="INC-RUN-002")
@pytest.mark.parametrize("stage", ["broker", "publisher", "http"])
async def test_close_failure_does_not_skip_other_resources(
    resources: SimpleNamespace, stage: str
) -> None:
    target = {
        "broker": resources.connection.close,
        "publisher": resources.publisher.close,
        "http": resources.http.aclose,
    }[stage]
    target.side_effect = RuntimeError("Injected close failure")
    app = runtime.app
    with pytest.RaisesGroup(
        pytest.RaisesExc(RuntimeError, match="Injected close failure"), allow_unwrapped=True
    ):
        async with app.router.lifespan_context(app):
            pass
    for close in (
        resources.connection.close,
        resources.publisher.close,
        resources.http.aclose,
        resources.redis.aclose,
        resources.engine.dispose,
    ):
        close.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.case(id="INC-RUN-003")
async def test_runtime_readiness_tracks_startup_and_shutdown(resources: SimpleNamespace) -> None:
    app = runtime.app
    async with ASGIClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        assert (await client.get("/ready")).status_code == 503
        async with app.router.lifespan_context(app):
            assert event.contains(resources.engine.sync_engine, "do_connect", postgres_connect)
            assert (await client.get("/health")).status_code == 200
            response = await client.get("/ready")
            assert response.status_code == 200 and response.json() == {"status": "ok"}
            resources.http.aclose.assert_not_awaited()
            resources.engine.dispose.assert_not_awaited()
        assert (await client.get("/ready")).status_code == 503
    resources.redis.ping.assert_awaited_once()
    resources.connection.close.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.case(id="INC-RUN-004")
@pytest.mark.parametrize("crash", [False, True])
async def test_dead_worker_does_not_leave_runtime_ready(
    resources: SimpleNamespace, crash: bool, caplog: pytest.LogCaptureFixture
) -> None:
    async def stop_early(stop: asyncio.Event, listen_dsn: str, **kwargs: object) -> None:
        if crash:
            raise RuntimeError("Injected worker failure")

    resources.relay.run = stop_early
    app = runtime.app
    async with app.router.lifespan_context(app):
        await asyncio.wait_for(app.state.workers.failed.wait(), timeout=1)
        async with ASGIClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            assert (await client.get("/ready")).status_code == 503
            assert (await client.get("/health")).status_code == 200
    resources.engine.dispose.assert_awaited_once()
    (record,) = [record for record in caplog.records if record.name == "src.core.lifecycle.workers"]
    assert record.__dict__["worker"] == "outbox"
    assert record.__dict__["error_type"] == ("RuntimeError" if crash else None)
    assert "Injected worker failure" not in caplog.text


@pytest.mark.asyncio
@pytest.mark.case(id="INC-RUN-005")
async def test_worker_shutdown_cancels_stalled_job(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(cfg.service, "worker_shutdown_seconds", 0.02)
    monkeypatch.setattr(cfg.service, "worker_cancel_seconds", 0.02)
    cancelled = asyncio.Event()

    async def blocked() -> None:
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.set()

    workers = BackgroundWorkers(asyncio.Event())
    workers.start("blocked", blocked())
    await asyncio.wait_for(workers.close(), timeout=1)
    assert cancelled.is_set()
    assert not workers.failed.is_set()


@pytest.mark.asyncio
@pytest.mark.case(id="INC-RUN-006")
async def test_worker_ignoring_cancel_cannot_block_close_indefinitely(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(cfg.service, "worker_shutdown_seconds", 0.02)
    monkeypatch.setattr(cfg.service, "worker_cancel_seconds", 0.02)
    release, finished = asyncio.Event(), asyncio.Event()

    async def ignore_cancel() -> None:
        try:
            while not release.is_set():
                try:
                    await release.wait()
                except asyncio.CancelledError:
                    continue
        finally:
            finished.set()

    workers = BackgroundWorkers(asyncio.Event())
    workers.start("uncooperative", ignore_cancel())
    try:
        with pytest.raises(TimeoutError, match="не остановились"):
            await asyncio.wait_for(workers.close(), timeout=1)
    finally:
        release.set()
        await asyncio.wait_for(finished.wait(), timeout=1)


@pytest.mark.case(id="INC-RUN-007")
def test_uvicorn_uses_the_module_app_with_lifespan(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tree = ast.parse(Path(runtime.__file__).read_text())
    for node in tree.body:
        if not isinstance(node, ast.Assign):
            continue
        for call in ast.walk(node.value):
            if isinstance(call, ast.Call):
                if isinstance(call.func, ast.Name):
                    assert call.func.id not in {
                        "create_async_engine",
                        "AmqpPublisher",
                        "OutboxRelay",
                    }
                elif isinstance(call.func, ast.Attribute):
                    assert call.func.attr not in {"AsyncClient", "from_url", "Event"}
    run = MagicMock()
    monkeypatch.setattr(runtime.uvicorn, "run", run)
    runtime.main()
    assert run.call_args.args == ("src.main:app",)
    assert "factory" not in run.call_args.kwargs
    assert run.call_args.kwargs["lifespan"] == "on"


@pytest.mark.case(id="INC-RUN-009")
def test_openapi_exposes_public_internal_and_health_operations() -> None:
    paths = runtime.app.openapi()["paths"]
    assert paths["/health"]["get"]
    assert paths["/ready"]["get"]
    overview = paths["/api/v1/overview"]["get"]
    project = next(param for param in overview["parameters"] if param["name"] == "project_id")
    assert project["in"] == "query" and project["required"]
    assert overview["responses"]["422"]["content"]["application/json"]["schema"] == {
        "$ref": "#/components/schemas/ValidationProblem"
    }
    callback = paths["/internal/v1/ai/results"]["post"]
    assert callback["requestBody"]["required"]
    assert "202" in callback["responses"]
