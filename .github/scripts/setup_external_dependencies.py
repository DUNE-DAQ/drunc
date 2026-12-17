"""Check out and install the external dependencies in a resolved manifest."""

from __future__ import annotations

import argparse
import json
import re
import shutil
import subprocess
from pathlib import Path

REPOSITORY_PATTERN = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")
SHA_PATTERN = re.compile(r"^[0-9a-fA-F]{40,64}$")
NAME_PATTERN = re.compile(r"^[A-Za-z0-9_.-]+$")


class SetupError(Exception):
    """An invalid or unresolvable external dependency setup."""


def _run(*command: str, cwd: Path | None = None) -> None:
    """Run a checked subprocess and convert failures into setup errors."""
    try:
        subprocess.run(command, cwd=cwd, check=True)
    except (OSError, subprocess.CalledProcessError) as error:
        raise SetupError(f"Command failed: {' '.join(command)}") from error


def _safe_remove(path: Path, workarea: Path) -> None:
    """Remove a stale package path after proving it is inside the workarea."""
    if not (path.exists() or path.is_symlink()):
        return
    resolved = path.resolve(strict=False)
    if workarea not in resolved.parents:
        raise SetupError(f"Package destination resolves outside the workarea: {path}")
    if path.is_dir() and not path.is_symlink():
        shutil.rmtree(path)
    else:
        path.unlink()


def setup_dependency(workarea: Path, dependency: dict, index: int) -> dict:
    """Check out, classify, install, and report one manifest dependency."""
    target = dependency.get("target_repository")
    source = dependency.get("source_repository")
    sha = dependency.get("sha")
    if (
        not isinstance(target, str)
        or not REPOSITORY_PATTERN.fullmatch(target)
        or not target.casefold().startswith("dune-daq/")
    ):
        raise SetupError(f"Invalid dependency target repository: {target!r}")
    if not isinstance(source, str) or not REPOSITORY_PATTERN.fullmatch(source):
        raise SetupError(f"Invalid dependency source repository: {source!r}")
    if not isinstance(sha, str) or not SHA_PATTERN.fullmatch(sha):
        raise SetupError(f"Invalid dependency SHA for {target}: {sha!r}")

    repository_name = target.split("/", 1)[1]
    if not NAME_PATTERN.fullmatch(repository_name):
        raise SetupError(f"Invalid dependency repository name: {repository_name!r}")
    checkout_root = workarea / ".dependency-checkouts"
    checkout_path = checkout_root / f"{repository_name}-{index}"
    checkout_root.mkdir(parents=True, exist_ok=True)
    _run("git", "clone", "--quiet", "--no-checkout", f"https://github.com/{source}.git", str(checkout_path))
    _run("git", "-C", str(checkout_path), "checkout", "--detach", sha)
    try:
        actual_sha = subprocess.check_output(
            ["git", "-C", str(checkout_path), "rev-parse", "HEAD"], text=True
        ).strip()
    except (OSError, subprocess.CalledProcessError) as error:
        raise SetupError(f"Could not verify the checkout for {target}") from error
    if actual_sha.casefold() != sha.casefold():
        raise SetupError(f"Checked out {actual_sha}, expected {sha} for {target}")

    if (checkout_path / "pyproject.toml").is_file() or (checkout_path / "setup.py").is_file():
        package_kind = "python"
        destination = workarea / "pythoncode" / repository_name
        python_install = True
    else:
        package_kind = "source"
        destination = workarea / "sourcecode" / repository_name
        python_install = False

    _safe_remove(workarea / "pythoncode" / repository_name, workarea)
    _safe_remove(workarea / "sourcecode" / repository_name, workarea)
    destination.parent.mkdir(parents=True, exist_ok=True)
    checkout_path.rename(destination)
    if python_install:
        _run("python", "-m", "pip", "install", "-e", f"{destination}[dev]")
    return {
        "target_repository": target,
        "source_repository": source,
        "sha": actual_sha,
        "destination": str(destination.relative_to(workarea)),
        "package_kind": package_kind,
        "python_install": python_install,
    }


def main() -> int:
    """Install every dependency described by a resolved manifest."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workarea", required=True, type=Path)
    parser.add_argument("--manifest", required=True, type=Path)
    arguments = parser.parse_args()
    try:
        manifest = json.loads(arguments.manifest.read_text(encoding="utf-8"))
        if not isinstance(manifest, dict) or not isinstance(manifest.get("dependencies"), list):
            raise SetupError("Dependency manifest must contain a dependencies list")
        workarea = arguments.workarea.resolve(strict=True)
        results = [
            setup_dependency(workarea, dependency, index)
            for index, dependency in enumerate(manifest["dependencies"])
        ]
        manifest["installed_dependencies"] = results
        arguments.manifest.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    except (OSError, json.JSONDecodeError, SetupError) as error:
        print(f"External dependency setup failed: {error}")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
