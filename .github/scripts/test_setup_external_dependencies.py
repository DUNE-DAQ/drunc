from __future__ import annotations

import pathlib
import sys

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).parent))

import setup_external_dependencies as setup  # noqa: E402

SHA = "a" * 40


def fake_git_commands(python_package: bool):
    def run(*command: str, cwd: pathlib.Path | None = None) -> None:
        if command[0:2] == ("git", "clone"):
            checkout = pathlib.Path(command[-1])
            checkout.mkdir(parents=True)
            (checkout / ("pyproject.toml" if python_package else "README.md")).write_text("content")

    return run


def test_detects_python_package_and_installs_dev_extra(tmp_path, monkeypatch) -> None:
    workarea = tmp_path / "workarea"
    workarea.mkdir()
    commands: list[tuple[str, ...]] = []

    def record_run(*command: str, cwd=None) -> None:
        commands.append(command)
        if command[:2] == ("git", "clone"):
            checkout = pathlib.Path(command[-1])
            checkout.mkdir(parents=True)
            (checkout / "pyproject.toml").write_text("content")

    monkeypatch.setattr(setup, "_run", record_run)
    monkeypatch.setattr(setup.subprocess, "check_output", lambda *args, **kwargs: SHA.encode())

    result = setup.setup_dependency(
        workarea,
        {
            "target_repository": "DUNE-DAQ/daqsystemtest",
            "source_repository": "fork/daqsystemtest",
            "sha": SHA,
        },
        0,
    )

    assert result["destination"] == "pythoncode/daqsystemtest"
    assert result["python_install"] is True
    assert any(command[:5] == ("python", "-m", "pip", "install", "-e") for command in commands)
    assert (workarea / "pythoncode/daqsystemtest/pyproject.toml").is_file()


def test_detects_source_package_without_python_install(tmp_path, monkeypatch) -> None:
    workarea = tmp_path / "workarea"
    workarea.mkdir()

    def clone_source(*command: str, cwd=None) -> None:
        if command[:2] == ("git", "clone"):
            checkout = pathlib.Path(command[-1])
            checkout.mkdir(parents=True)
            (checkout / "README.md").write_text("content")

    monkeypatch.setattr(setup, "_run", clone_source)
    monkeypatch.setattr(setup.subprocess, "check_output", lambda *args, **kwargs: SHA.encode())

    result = setup.setup_dependency(
        workarea,
        {
            "target_repository": "DUNE-DAQ/erskafka",
            "source_repository": "DUNE-DAQ/erskafka",
            "sha": SHA,
        },
        0,
    )

    assert result["destination"] == "sourcecode/erskafka"
    assert result["python_install"] is False
    assert (workarea / "sourcecode/erskafka/README.md").is_file()


def test_rejects_invalid_manifest_fields_before_checkout(tmp_path) -> None:
    with pytest.raises(setup.SetupError, match="target repository"):
        setup.setup_dependency(
            tmp_path,
            {"target_repository": "OTHER/repository", "source_repository": "OTHER/repository", "sha": SHA},
            0,
        )
