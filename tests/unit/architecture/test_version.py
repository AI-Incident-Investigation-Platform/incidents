import tomllib
from pathlib import Path

import pytest

from src.core.config import cfg
from src.main import app


@pytest.mark.case(id="RELEASE-001")
def test_release_version() -> None:
    root = Path(__file__).resolve().parents[3]
    with (root / "pyproject.toml").open("rb") as source:
        version = tomllib.load(source)["project"]["version"]
    assert cfg.service.version == version
    assert app.openapi()["info"]["version"] == version
