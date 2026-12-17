"""Write a resolved dependency manifest to the GitHub Actions summary."""

from __future__ import annotations

import argparse
import html
import json
from pathlib import Path

from lib_github_api import append_summary


def cell(value: object) -> str:
    text = html.escape(str(value), quote=False).replace("\\", "\\\\")
    for character in "|`*_{}[]()#+.!":
        text = text.replace(character, f"\\{character}")
    return text.replace("\r", " ").replace("\n", " ")


def render(manifest: dict) -> str:
    rows = [
        "| External dependency | Selection | Source and branch | Revision |",
        "| --- | --- | --- | --- |",
    ]
    for dependency in manifest.get("dependencies", []):
        selection = dependency["selection"]
        if selection == "pull_request":
            selection_text = f"[PR #{dependency['pull_number']}]({dependency['pull_url']})"
        else:
            selection_text = f"branch {cell(dependency['branch'])}"
        source = f"{cell(dependency['source_repository'])} ({cell(dependency['branch'])})"
        sha = dependency["sha"]
        commit = f"https://github.com/{dependency['source_repository']}/commit/{sha}"
        rows.append(
            f"| {cell(dependency['target_repository'])} | {selection_text} | {source} | [{cell(sha)}]({commit}) |"
        )
    if not manifest.get("dependencies"):
        rows.append("| None | Nightly supplied | All dependencies | No overrides |")

    main = manifest["main"]
    metadata = [
        "### External dependency selection",
        "",
        f"Resolved: {cell(manifest['resolved_at'])} UTC",
        f"Run: {cell(manifest['run_id'])}, attempt {cell(manifest['run_attempt'])}",
        f"Main revision: {cell(main['revision_kind'])} ({cell(main['sha'])})",
        "",
        *rows,
    ]
    return "\n".join(metadata)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", required=True, type=Path)
    arguments = parser.parse_args()
    manifest = json.loads(arguments.manifest.read_text(encoding="utf-8"))
    if not isinstance(manifest, dict):
        raise ValueError("Dependency manifest must be an object")
    append_summary(render(manifest))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
