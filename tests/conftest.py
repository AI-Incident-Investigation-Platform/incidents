import asyncio
import os
import socket
import subprocess
import sys
import time
import tomllib
from collections.abc import AsyncIterator, Sequence
from contextlib import ExitStack
from dataclasses import dataclass
from pathlib import Path

import aio_pika
import pytest
import pytest_asyncio
import redis
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine
from testcontainers.community.postgres import PostgresContainer
from testcontainers.core.container import DockerContainer

from src.core.db.models import Base

TESTS_ROOT = Path(__file__).resolve().parent


@dataclass(frozen=True)
class TestResources:
    database_url: str
    database_name: str
    cache_host: str
    cache_port: int


TEST_RESOURCES = pytest.StashKey[TestResources]()

for variable in ("AIIP_TEST_DATABASE_URL", "AIIP_TEST_RABBITMQ_URL"):
    os.environ.pop(variable, None)

# Применяется до импорта приложения: рабочие адреса и креды не участвуют
# в тестах. Integration использует отдельно выданные тестовые URL.
os.environ.update(
    {
        "DATABASE__POSTGRES_HOST": "127.0.0.1",
        "DATABASE__POSTGRES_PORT": "1",
        "DATABASE__POSTGRES_DB": "incidents_test_forbidden",
        "DATABASE__POSTGRES_USERNAME": "test_only",
        "DATABASE__POSTGRES_PASSWORD": "test_only",
        "CACHE__HOST": "127.0.0.1",
        "CACHE__PORT": "1",
        "CACHE__PASSWORD": "test_only",
        "CACHE__DB": "0",
        "CACHE__KEY_PREFIX": "incidents_test:",
        "RABBITMQ__URL": "amqp://test_only:test_only@127.0.0.1:1/incidents_test",
        "AUTH__URL": "http://127.0.0.1:1",
        "AUTH__CLIENT_ID": "incidents_test",
        "AUTH__CLIENT_SECRET": "test_only",
        "PROJECTS__URL": "http://127.0.0.1:1",
        "AI_BACKEND__URL": "http://127.0.0.1:1",
        "SERVICE__ALLOWED_ORIGINS": '["http://localhost", "https://localhost"]',
    }
)


def pytest_sessionstart(session: pytest.Session) -> None:
    if session.config.option.collectonly:
        return
    requested = {
        Path(argument.split("::", 1)[0]).resolve()
        for argument in session.config.args
        if not argument.startswith("-")
    }
    integration = TESTS_ROOT / "integration"
    if not any(
        path == integration or path in integration.parents or integration in path.parents
        for path in requested
    ):
        return
    resources = ExitStack()
    session.config.add_cleanup(resources.close)
    try:
        postgres = resources.enter_context(
            PostgresContainer(
                "postgres:18.6-alpine",
                username="test_only",
                password="test_only",
                dbname="incidents_test_suite",
            )
        )
        host = postgres.get_container_host_ip()
        if host not in {"127.0.0.1", "localhost", "::1"}:
            raise RuntimeError("Integration requires local containers")
        os.environ.update(
            {
                "DATABASE__POSTGRES_HOST": host,
                "DATABASE__POSTGRES_PORT": str(postgres.get_exposed_port(5432)),
                "DATABASE__POSTGRES_DB": postgres.dbname,
            }
        )
        if not postgres.dbname.startswith("incidents_test_"):
            raise RuntimeError("Unsafe test database name")
        os.environ["AIIP_TEST_DATABASE_URL"] = (
            f"postgresql+asyncpg://test_only:test_only@{host}:"
            f"{postgres.get_exposed_port(5432)}/{postgres.dbname}"
        )
        subprocess.run(
            [sys.executable, "-m", "alembic", "upgrade", "head"],
            cwd=TESTS_ROOT.parent,
            env=os.environ.copy(),
            check=True,
        )
        dragonfly = resources.enter_context(
            DockerContainer("docker.dragonflydb.io/dragonflydb/dragonfly:v2.0.2")
            .with_command("--requirepass=test_only")
            .with_exposed_ports(6379)
        )
        os.environ.update(
            {
                "CACHE__HOST": dragonfly.get_container_host_ip(),
                "CACHE__PORT": str(dragonfly.get_exposed_port(6379)),
            }
        )
        probe = redis.Redis(
            host=os.environ["CACHE__HOST"],
            port=int(os.environ["CACHE__PORT"]),
            password="test_only",
            socket_timeout=1,
            socket_connect_timeout=1,
        )
        try:
            deadline = time.monotonic() + 30
            while True:
                try:
                    probe.ping()
                    break
                except redis.RedisError:
                    if time.monotonic() >= deadline:
                        raise
                    time.sleep(0.2)
        finally:
            probe.close()
        rabbit = resources.enter_context(
            DockerContainer("rabbitmq:4.3.5-alpine")
            .with_env("RABBITMQ_DEFAULT_USER", "test_only")
            .with_env("RABBITMQ_DEFAULT_PASS", "test_only")
            .with_env("RABBITMQ_DEFAULT_VHOST", "incidents_test")
            .with_exposed_ports(5672)
        )
        url = (
            f"amqp://test_only:test_only@{rabbit.get_container_host_ip()}:"
            f"{rabbit.get_exposed_port(5672)}/incidents_test"
        )
        asyncio.run(wait_for_rabbitmq(url))
        os.environ["AIIP_TEST_RABBITMQ_URL"] = url
        os.environ["RABBITMQ__URL"] = url
        session.config.stash[TEST_RESOURCES] = TestResources(
            database_url=os.environ["AIIP_TEST_DATABASE_URL"],
            database_name=postgres.dbname,
            cache_host=dragonfly.get_container_host_ip(),
            cache_port=int(dragonfly.get_exposed_port(6379)),
        )
    except Exception as exc:
        resources.close()
        pytest.exit(
            "Integration setup failed; Docker and local test dependencies are required "
            f"({type(exc).__name__})",
            returncode=2,
        )


async def wait_for_rabbitmq(url: str) -> None:
    deadline = time.monotonic() + 60
    while True:
        try:
            connection = await aio_pika.connect(url, timeout=2)
            await connection.close()
            return
        except aio_pika.exceptions.AMQPError, OSError, TimeoutError:
            if time.monotonic() >= deadline:
                raise
            await asyncio.sleep(0.2)


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    with (TESTS_ROOT / "scenarios.toml").open("rb") as source:
        rows = tomllib.load(source)["scenario"]
    manifest = {}
    for row in rows:
        case_id = row["id"]
        if case_id in manifest:
            raise pytest.UsageError(f"duplicate scenario: {case_id}")
        if row["layer"] not in {"unit", "integration"}:
            raise pytest.UsageError(f"invalid scenario layer: {case_id}")
        manifest[case_id] = row

    seen: dict[str, str] = {}
    for item in items:
        marker = item.get_closest_marker("case")
        if marker is None:
            raise pytest.UsageError(f"missing @pytest.mark.case: {item.nodeid}")
        case_id = marker.kwargs.get("id")
        if not isinstance(case_id, str) or case_id not in manifest:
            raise pytest.UsageError(f"unknown scenario: {case_id} ({item.nodeid})")
        test_id = item.nodeid.split("[", 1)[0]
        if seen.setdefault(case_id, test_id) != test_id:
            raise pytest.UsageError(f"scenario has multiple tests: {case_id}")
        layer = Path(str(item.path)).relative_to(TESTS_ROOT).parts[0]
        if layer != manifest[case_id]["layer"]:
            raise pytest.UsageError(f"scenario layer mismatch: {case_id}")

    # При точечном запуске не требуем собрать остальные тесты; при запуске
    # полного слоя или дерева гарантируем, что манифест не содержит сирот.
    requested = {
        Path(argument).resolve() for argument in config.args if not argument.startswith("-")
    }
    layers = {
        layer
        for layer in ("unit", "integration")
        if TESTS_ROOT in requested or TESTS_ROOT / layer in requested
    }
    missing = {case_id for case_id, row in manifest.items() if row["layer"] in layers} - seen.keys()
    if missing:
        raise pytest.UsageError("scenarios without tests: " + ", ".join(sorted(missing)))


@pytest.fixture(autouse=True)
def block_external_network(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> None:
    layer = Path(str(request.node.path)).relative_to(TESTS_ROOT).parts[0]
    real_connect = socket.socket.connect
    real_connect_ex = socket.socket.connect_ex
    real_getaddrinfo = socket.getaddrinfo

    def check(host: object) -> None:
        if layer == "integration" and host in {"127.0.0.1", "::1", "localhost"}:
            return
        raise RuntimeError(f"network is forbidden in {layer} tests")

    def connect(sock: socket.socket, address: tuple[object, ...] | str) -> None:
        check(address[0] if isinstance(address, tuple) else None)
        real_connect(sock, address)

    def connect_ex(sock: socket.socket, address: tuple[object, ...] | str) -> int:
        check(address[0] if isinstance(address, tuple) else None)
        return real_connect_ex(sock, address)

    def getaddrinfo(
        host: str | bytes | None,
        port: str | int | None,
        family: int = 0,
        type: int = 0,
        proto: int = 0,
        flags: int = 0,
    ) -> Sequence[tuple[socket.AddressFamily, socket.SocketKind, int, str, tuple[object, ...]]]:
        check(host)
        return real_getaddrinfo(host, port, family, type, proto, flags)

    monkeypatch.setattr(socket.socket, "connect", connect)
    monkeypatch.setattr(socket.socket, "connect_ex", connect_ex)
    monkeypatch.setattr(socket, "getaddrinfo", getaddrinfo)


@pytest_asyncio.fixture(autouse=True)
async def clean_integration_data(request: pytest.FixtureRequest) -> AsyncIterator[None]:
    yield
    if Path(str(request.node.path)).relative_to(TESTS_ROOT).parts[0] != "integration":
        return
    resources = request.config.stash.get(TEST_RESOURCES, None)
    if resources is None:
        raise RuntimeError("Cleanup requires containers owned by this test session")
    if not resources.database_name.startswith("incidents_test_"):
        raise RuntimeError("Unsafe test database name")
    engine = create_async_engine(resources.database_url)
    try:
        async with engine.begin() as connection:
            names = ", ".join(f'"{name}"' for name in Base.metadata.tables)
            await connection.execute(text(f"TRUNCATE TABLE {names} CASCADE"))
    finally:
        await engine.dispose()
    cache = Redis(
        host=resources.cache_host,
        port=resources.cache_port,
        password="test_only",
    )
    try:
        await cache.flushdb()
    finally:
        await cache.aclose()
