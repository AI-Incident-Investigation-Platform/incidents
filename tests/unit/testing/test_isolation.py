import os
import socket
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

from src.core.config import cfg


@pytest.mark.case(id="INC-TEST-001")
@pytest.mark.parametrize("operation", ["connect", "connect_ex", "dns"])
def test_unit_network_is_blocked(operation: str) -> None:
    with socket.socket() as connection, pytest.raises(RuntimeError, match="network is forbidden"):
        if operation == "dns":
            socket.getaddrinfo("outside.invalid", 443)
        else:
            getattr(connection, operation)(("127.0.0.1", 1))


@pytest.mark.case(id="INC-TEST-002")
def test_application_uses_test_only_credentials_and_addresses() -> None:
    assert cfg.database.postgres_db.startswith("incidents_test_")
    assert cfg.database.postgres_host == os.environ["DATABASE__POSTGRES_HOST"]
    assert cfg.cache.host == os.environ["CACHE__HOST"]
    assert cfg.database.postgres_host in {"127.0.0.1", "localhost", "::1"}
    assert cfg.cache.host in {"127.0.0.1", "localhost", "::1"}
    assert cfg.database.postgres_port == int(os.environ["DATABASE__POSTGRES_PORT"])
    assert cfg.cache.port == int(os.environ["CACHE__PORT"])
    assert cfg.database.postgres_password == cfg.cache.password == "test_only"
    assert cfg.auth.client_id == "incidents_test"
    assert cfg.auth.client_secret == "test_only"
    assert cfg.auth.url == cfg.projects.url == cfg.ai_backend.url == "http://127.0.0.1:1"
    assert cfg.rabbitmq.url == os.environ["RABBITMQ__URL"]


@pytest.mark.case(id="INC-TEST-003")
@pytest.mark.parametrize(
    ("selection", "expected"),
    [
        (".", True),
        ("tests", True),
        ("tests/integration/test_manual.py", True),
        ("tests/unit", False),
    ],
)
def test_container_setup_covers_root_selection_and_discards_inherited_urls(
    selection: str, expected: bool
) -> None:
    root = Path(__file__).resolve().parents[3]
    script = textwrap.dedent(
        """
        import os
        import runpy
        import sys
        from types import SimpleNamespace
        import pytest

        os.environ["AIIP_TEST_DATABASE_URL"] = "inherited-test-database"
        os.environ["AIIP_TEST_RABBITMQ_URL"] = "inherited-test-broker"
        namespace = runpy.run_path("tests/conftest.py")
        assert "AIIP_TEST_DATABASE_URL" not in os.environ
        assert "AIIP_TEST_RABBITMQ_URL" not in os.environ
        attempted = []
        def fake_postgres(*args, **kwargs):
            attempted.append(True)
            raise RuntimeError("container-boundary")
        hook = namespace["pytest_sessionstart"]
        hook.__globals__["PostgresContainer"] = fake_postgres
        config = SimpleNamespace(
            args=[sys.argv[1]], option=SimpleNamespace(collectonly=False),
            add_cleanup=lambda callback: None
        )
        try:
            hook(SimpleNamespace(config=config))
        except pytest.exit.Exception as exc:
            assert exc.returncode == 2
        assert bool(attempted) == (sys.argv[2] == "True")
        """
    )
    result = subprocess.run(
        [sys.executable, "-c", script, selection, str(expected)],
        cwd=root,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
