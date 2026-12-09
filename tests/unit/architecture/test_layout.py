import ast
from pathlib import Path

import pytest

from src.core.config.config import BASE_DIR, TOML_SETTINGS_PATH


@pytest.mark.case(id="INC-ARCH-001")
def test_config_and_database_packages_have_single_locations() -> None:
    root = Path(__file__).resolve().parents[3]
    assert root == BASE_DIR
    assert root / "config.toml" == TOML_SETTINGS_PATH
    assert (root / "src/core/config/__init__.py").is_file()
    assert (root / "src/core/config/config.py").is_file()
    assert not (root / "src/config.py").exists()
    assert not list((root / "src/config").glob("*.py"))
    for package in ("models", "dto", "repositories"):
        assert (root / f"src/core/db/{package}/__init__.py").is_file()
    assert not list((root / "src/core/db").glob("*repository.py"))


@pytest.mark.case(id="INC-ARCH-002")
def test_database_dtos_do_not_import_io_or_http_libraries() -> None:
    root = Path(__file__).resolve().parents[3] / "src/core/db/dto"
    violations = []
    for path in root.glob("*.py"):
        tree = ast.parse(path.read_text())
        for node in ast.walk(tree):
            modules = []
            if isinstance(node, ast.ImportFrom):
                modules = [node.module or ""]
            elif isinstance(node, ast.Import):
                modules = [alias.name for alias in node.names]
            else:
                continue
            for module in modules:
                if module.startswith(("sqlalchemy", "pydantic", "fastapi", "httpx", "src.api")):
                    violations.append(f"{path.name}:{node.lineno}: {module}")
    assert not violations, "\n".join(violations)


@pytest.mark.case(id="INC-ARCH-003")
def test_old_config_and_repository_imports_are_not_used() -> None:
    root = Path(__file__).resolve().parents[3]
    forbidden = {
        "src.config",
        "src.core.db.repository",
        "src.core.db.alert_repository",
        "src.core.db.investigation_repository",
        "src.core.db.callback_repository",
        "src.core.db.dispatch_repository",
        "src.core.db.cleanup_repository",
    }
    violations = []
    for folder in ("src", "tests", "alembic"):
        for path in (root / folder).rglob("*.py"):
            tree = ast.parse(path.read_text())
            for node in ast.walk(tree):
                modules = []
                if isinstance(node, ast.ImportFrom):
                    modules = [node.module or ""]
                elif isinstance(node, ast.Import):
                    modules = [alias.name for alias in node.names]
                else:
                    continue
                for module in modules:
                    if any(module == old or module.startswith(old + ".") for old in forbidden):
                        violations.append(f"{path.relative_to(root)}:{node.lineno}: {module}")
    assert not violations, "\n".join(violations)


@pytest.mark.case(id="INC-ARCH-006")
def test_services_and_workers_access_data_through_uow() -> None:
    root = Path(__file__).resolve().parents[3]
    violations = []
    paths = [
        *(root / "src/api").rglob("service.py"),
        *(root / "src/worker").rglob("*.py"),
        root / "src/core/ai/callbacks.py",
    ]
    for path in paths:
        for node in ast.walk(ast.parse(path.read_text())):
            if not isinstance(node, ast.Call):
                continue
            target = node.func
            if isinstance(target, ast.Name) and target.id.endswith("Repository"):
                violations.append(f"{path.relative_to(root)}:{node.lineno}: {target.id}")
            if (
                isinstance(target, ast.Attribute)
                and isinstance(target.value, ast.Name)
                and target.value.id == "session"
                and target.attr
                in {"add", "get", "flush", "execute", "scalar", "scalars", "commit", "rollback"}
            ):
                violations.append(f"{path.relative_to(root)}:{node.lineno}: session.{target.attr}")
    assert not violations, "\n".join(violations)


@pytest.mark.case(id="INC-ARCH-007")
def test_imports_follow_layer_and_domain_boundaries() -> None:
    root = BASE_DIR / "src"
    domains = {path.name for path in (root / "api").iterdir() if (path / "router.py").is_file()}
    violations = []
    for path in root.rglob("*.py"):
        relative = path.relative_to(root)
        layer, *location = relative.parts
        forbidden = set()
        if layer == "worker" or (layer == "core" and location[0] not in {"di.py", "di"}):
            forbidden.add("src.api")
        if layer == "api" and location[0] in domains:
            forbidden.update(f"src.api.{domain}" for domain in domains - {location[0]})
        if relative == Path("core/ai/callbacks.py"):
            forbidden.update({"fastapi", "pydantic", "src.core.ai.schemas"})
        if not forbidden:
            continue
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.ImportFrom) and node.module:
                modules = [node.module, *(f"{node.module}.{alias.name}" for alias in node.names)]
            elif isinstance(node, ast.Import):
                modules = [alias.name for alias in node.names]
            else:
                continue
            for module in modules:
                if any(module == prefix or module.startswith(prefix + ".") for prefix in forbidden):
                    violations.append(f"{relative}:{node.lineno}: {module}")
                    break
    assert not violations, "\n".join(violations)
