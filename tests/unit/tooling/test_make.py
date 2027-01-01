import os
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]


@pytest.fixture
def tools(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    binaries = tmp_path / "bin"
    binaries.mkdir()
    for name in ("docker", "k3d"):
        tool = binaries / name
        tool.write_text(
            f'#!/bin/sh\nprintf "%s\\n" "$0 $*" >> "$CALLS"\nexit "${{{name.upper()}_EXIT:-0}}"\n'
        )
        tool.chmod(0o755)
    monkeypatch.setenv("PATH", f"{binaries}:{os.environ['PATH']}")
    monkeypatch.setenv("CALLS", str(tmp_path / "calls"))
    monkeypatch.setenv("DOCKER_EXIT", "0")
    monkeypatch.setenv("K3D_EXIT", "0")
    kubectl = binaries / "kubectl"
    kubectl.write_text(
        '#!/bin/sh\nprintf "%s\\n" "$*" >> "$CALLS"\n'
        'case "$*" in\n'
        '  *"create secret"*) printf "kind: Secret\\n"; exit "${CREATE_EXIT:-0}";;\n'
        '  "kustomize "*) printf "kind: Deployment\\n"; exit "${KUSTOMIZE_EXIT:-0}";;\n'
        '  *"apply -f -"*) cat >/dev/null; exit "${APPLY_EXIT:-0}";;\n'
        "esac\n"
    )
    kubectl.chmod(0o755)
    for name in ("CREATE_EXIT", "KUSTOMIZE_EXIT", "APPLY_EXIT"):
        monkeypatch.setenv(name, "0")
    return tmp_path


@pytest.mark.case(id="INC-BUILD-001")
@pytest.mark.parametrize("failed_tool", ["docker", "k3d"])
def test_failed_build_preserves_previous_tag(
    tools: Path, monkeypatch: pytest.MonkeyPatch, failed_tool: str
) -> None:
    tag = tools / ".image-tag"
    tag.write_text("aiip-incidents:previous\n")
    monkeypatch.setenv(f"{failed_tool.upper()}_EXIT", "42")
    result = subprocess.run(
        ["make", "-f", str(ROOT / "Makefile"), "build"],
        cwd=tools,
        capture_output=True,
        text=True,
    )
    assert result.returncode != 0
    assert tag.read_text() == "aiip-incidents:previous\n"
    calls = (tools / "calls").read_text().splitlines()
    assert len(calls) == (1 if failed_tool == "docker" else 2)


@pytest.mark.case(id="INC-BUILD-002")
def test_successful_build_writes_tag_after_import(tools: Path) -> None:
    result = subprocess.run(
        ["make", "-f", str(ROOT / "Makefile"), "build"],
        cwd=tools,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    tag = (tools / ".image-tag").read_text().strip()
    assert tag.startswith("aiip-incidents:")
    calls = (tools / "calls").read_text().splitlines()
    assert len(calls) == 2
    assert f"docker build --build-context kit=../aiip-kit -t {tag} ." in calls[0]
    assert f"k3d image import {tag} -c aiip" in calls[1]


@pytest.mark.case(id="INC-BUILD-003")
def test_failed_config_generation_leaves_no_partial_file(tmp_path: Path) -> None:
    (tmp_path / "config.toml.example").write_text('[service]\nname = "incidents"\n[database]\n')
    result = subprocess.run(
        ["make", "-f", str(ROOT / "Makefile"), "config", "MAKE=false"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
    )
    assert result.returncode != 0
    assert not (tmp_path / "config.toml").exists()
    assert not list(tmp_path.glob(".config.toml.*"))


@pytest.mark.case(id="INC-BUILD-004")
def test_existing_config_is_not_overwritten(tmp_path: Path) -> None:
    config = tmp_path / "config.toml"
    config.write_text("existing-config\n")
    result = subprocess.run(
        ["make", "-f", str(ROOT / "Makefile"), "config", "MAKE=true"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
    )
    assert result.returncode != 0
    assert config.read_text() == "existing-config\n"


@pytest.mark.case(id="INC-BUILD-005")
def test_config_is_published_atomically_with_private_permissions(tmp_path: Path) -> None:
    (tmp_path / "config.toml.example").write_text('[service]\nname = "incidents"\n[database]\n')
    result = subprocess.run(
        ["make", "-f", str(ROOT / "Makefile"), "config", "MAKE=true"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    config = tmp_path / "config.toml"
    assert config.read_text() == '[service]\nname = "incidents"\n'
    assert config.stat().st_mode & 0o777 == 0o600
    assert not list(tmp_path.glob(".config.toml.*"))


@pytest.mark.case(id="INC-BUILD-006")
@pytest.mark.parametrize(
    ("target", "failure"),
    [("secret", "CREATE_EXIT"), ("deploy", "KUSTOMIZE_EXIT"), ("deploy", "APPLY_EXIT")],
)
def test_pipeline_failure_stops_deployment(
    tools: Path, monkeypatch: pytest.MonkeyPatch, target: str, failure: str
) -> None:
    (tools / "config.toml").write_text("test-only\n")
    (tools / ".image-tag").write_text("aiip-incidents:test\n")
    (tools / "k8s").mkdir()
    (tools / "k8s" / "deployment.yaml").write_text("image: aiip-incidents:dev\n")
    monkeypatch.setenv(failure, "42")
    result = subprocess.run(
        ["make", "-f", str(ROOT / "Makefile"), target],
        cwd=tools,
        capture_output=True,
        text=True,
    )
    assert result.returncode != 0
    assert "rollout" not in (tools / "calls").read_text()


@pytest.mark.case(id="INC-BUILD-007")
@pytest.mark.parametrize("failure", ["secret", "migrate-job", "deploy", "none"])
def test_parallel_up_runs_stages_in_order_and_stops_on_failure(
    tools: Path, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    recursive_make = tools / "recursive-make"
    recursive_make.write_text(
        '#!/bin/sh\nprintf "%s\\n" "$1" >> "$STAGES"\n'
        'if [ "$1" = "$FAILED_STAGE" ]; then exit 42; fi\n'
    )
    recursive_make.chmod(0o755)
    monkeypatch.setenv("STAGES", str(tools / "stages"))
    monkeypatch.setenv("FAILED_STAGE", failure)
    result = subprocess.run(
        ["make", "-j4", "-f", str(ROOT / "Makefile"), "up", f"MAKE={recursive_make}"],
        cwd=tools,
        capture_output=True,
        text=True,
    )
    stages = ["secret", "migrate-job", "deploy"]
    expected = stages if failure == "none" else stages[: stages.index(failure) + 1]
    assert (tools / "stages").read_text().splitlines() == expected
    assert (result.returncode == 0) == (failure == "none")
