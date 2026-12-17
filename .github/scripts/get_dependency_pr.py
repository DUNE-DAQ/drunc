"""Resolve explicit external dependency branches and pull requests."""

from __future__ import annotations

import argparse
import html
import json
import os
import re
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable
from urllib.parse import quote, urlsplit

from lib_github_api import (
    GitHubApi,
    GitHubApiError,
    GitHubApiTransportError,
    RoutingError,
    append_summary,
)

START_MARKER = "<!-- dependency-prs:start:v1 -->"
END_MARKER = "<!-- dependency-prs:end:v1 -->"
MAIN_REPOSITORY = "DUNE-DAQ/drunc"
REPOSITORY_PART = r"[A-Za-z0-9][A-Za-z0-9_.-]*"
SHA_PATTERN = re.compile(r"^[0-9a-fA-F]{40,64}$")
TRANSIENT_STATUSES = {429, 500, 502, 503, 504}


class DependencyError(Exception):
    """An invalid declaration or unresolvable dependency."""


@dataclass(frozen=True)
class DependencyReference:
    """A dependency repository selected by branch or pull request."""

    owner: str
    repository: str
    number: int | None = None
    branch: str | None = None

    @property
    def full_name(self) -> str:
        """Return the normalized owner/repository identifier."""
        return f"{self.owner}/{self.repository}"


def repository_identity(value: object, context: str) -> str:
    """Validate and return an owner/repository identity."""
    if not isinstance(value, str) or value.count("/") != 1:
        raise DependencyError(f"{context} must be owner/repository")
    owner, repository = value.split("/", 1)
    if not re.fullmatch(REPOSITORY_PART, owner) or not re.fullmatch(
        REPOSITORY_PART, repository
    ):
        raise DependencyError(f"{context} must be owner/repository")
    return f"{owner}/{repository}"


def parse_url(value: str) -> DependencyReference:
    """Parse an HTTPS GitHub pull-request URL."""
    try:
        parsed = urlsplit(value)
        port = parsed.port
    except ValueError as error:
        raise ValueError("malformed GitHub URL") from error
    if (
        parsed.scheme.casefold() != "https"
        or parsed.hostname is None
        or parsed.hostname.casefold() != "github.com"
        or parsed.username is not None
        or parsed.password is not None
        or port is not None
    ):
        raise ValueError("dependency URLs must use https://github.com")
    match = re.fullmatch(
        rf"/({REPOSITORY_PART})/({REPOSITORY_PART})/pull/([1-9][0-9]*)/?",
        parsed.path,
    )
    if not match:
        raise ValueError("URL must point to a pull request, not an issue or subpage")
    return DependencyReference(match[1], match[2], number=int(match[3]))


def parse_reference(value: str) -> DependencyReference:
    """Parse shorthand, branch, URL, or Markdown-link dependency syntax."""
    link = re.fullmatch(r"\[([^\[\]]+)\]\(([^\s()]+)\)", value)
    if link:
        value = link[2]
    elif value.startswith("<") and value.endswith(">"):
        value = value[1:-1]
    if value.casefold().startswith("https://"):
        return parse_url(value)

    pull = re.fullmatch(
        rf"({REPOSITORY_PART})/({REPOSITORY_PART})#([1-9][0-9]*)", value
    )
    if pull:
        return DependencyReference(pull[1], pull[2], number=int(pull[3]))

    branch_match = re.fullmatch(rf"({REPOSITORY_PART})/({REPOSITORY_PART})@(.+)", value)
    if branch_match:
        branch = branch_match[3]
        if (
            any(character.isspace() or ord(character) < 32 for character in branch)
            or branch in {".", ".."}
            or branch.startswith("/")
            or branch.endswith("/")
            or ".." in branch
        ):
            raise ValueError("branch name is not a valid Git reference")
        return DependencyReference(branch_match[1], branch_match[2], branch=branch)

    raise ValueError(
        "expected owner/repository#number, owner/repository@branch, or a GitHub pull URL"
    )


def parse_description(body: str | None) -> list[DependencyReference]:
    """Extract and validate dependency references from the marked PR section."""
    lines = (body or "").splitlines()
    starts = [index for index, line in enumerate(lines) if line.strip() == START_MARKER]
    ends = [index for index, line in enumerate(lines) if line.strip() == END_MARKER]
    if not starts and not ends:
        return []
    if len(starts) != 1 or len(ends) != 1:
        raise DependencyError(
            "Dependency section must contain exactly one start and end marker"
        )
    if starts[0] >= ends[0]:
        raise DependencyError(
            "Dependency section start marker must precede its end marker"
        )

    references: list[DependencyReference] = []
    seen: set[str] = set()
    for raw_line in lines[starts[0] + 1 : ends[0]]:
        line = raw_line.strip()
        if not line:
            continue
        indentation = len(raw_line) - len(raw_line.lstrip(" \t"))
        if indentation >= 2 or raw_line.startswith("\t"):
            raise DependencyError(
                f"Invalid dependency line {raw_line!r}: nested bullets are not allowed"
            )
        bullet = re.fullmatch(r"[-*+]\s+(.+)", line)
        if not bullet:
            raise DependencyError(
                f"Invalid dependency line {raw_line!r}: use one reference per bullet"
            )
        try:
            reference = parse_reference(bullet[1])
        except ValueError as error:
            raise DependencyError(
                f"Invalid dependency line {raw_line!r}: {error}"
            ) from error
        key = reference.full_name.casefold()
        if key == MAIN_REPOSITORY.casefold():
            raise DependencyError(
                f"Invalid dependency line {raw_line!r}: {MAIN_REPOSITORY} uses the workflow-selected revision"
            )
        if reference.owner.casefold() != "dune-daq":
            raise DependencyError(
                f"Invalid dependency line {raw_line!r}: dependency targets must be in DUNE-DAQ"
            )
        if key in seen:
            raise DependencyError(
                f"Invalid dependency line {raw_line!r}: only one dependency per repository is allowed"
            )
        seen.add(key)
        references.append(reference)
    return references


def get_json(
    api: GitHubApi,
    owner: str,
    repository: str,
    endpoint: str,
    *,
    attempts: int = 3,
    sleeper: Callable[[float], None] = time.sleep,
) -> dict:
    """Fetch one GitHub API object with bounded transient retries."""
    for attempt in range(attempts):
        try:
            response = api.request_repository(owner, repository, "GET", endpoint)
            if not isinstance(response, dict):
                raise DependencyError(
                    f"GitHub returned invalid metadata for {owner}/{repository}/{endpoint}"
                )
            return response
        except GitHubApiError as error:
            retryable = error.status in TRANSIENT_STATUSES
            detail = str(error)
        except GitHubApiTransportError as error:
            retryable = True
            detail = str(error)
        except RoutingError as error:
            raise DependencyError(
                f"Could not resolve {owner}/{repository}/{endpoint}: {error}"
            ) from error
        if not retryable or attempt + 1 == attempts:
            raise DependencyError(
                f"Could not resolve {owner}/{repository}/{endpoint} after {attempt + 1} attempts: {detail}"
            )
        sleeper(0.25 * (attempt + 1))
    raise DependencyError(f"Could not resolve {owner}/{repository}/{endpoint}")


def resolve_pull(api: GitHubApi, reference: DependencyReference) -> dict:
    """Resolve an open pull request to its source repository, branch, and SHA."""
    pull = get_json(
        api, reference.owner, reference.repository, f"pulls/{reference.number}"
    )
    if pull.get("number") != reference.number or pull.get("state") != "open":
        raise DependencyError(
            f"Dependency PR {reference.full_name}#{reference.number} is not an open matching PR"
        )
    base = pull.get("base", {}).get("repo", {})
    if base.get("full_name", "").casefold() != reference.full_name.casefold():
        raise DependencyError(
            f"Dependency PR {reference.full_name}#{reference.number} targets a different repository"
        )
    head = pull.get("head")
    head_repo = head.get("repo") if isinstance(head, dict) else None
    source = head_repo.get("full_name") if isinstance(head_repo, dict) else None
    branch = head.get("ref") if isinstance(head, dict) else None
    sha = head.get("sha") if isinstance(head, dict) else None
    source = repository_identity(source, "Head repository")
    if (
        not isinstance(branch, str)
        or not branch
        or not isinstance(sha, str)
        or not SHA_PATTERN.fullmatch(sha)
    ):
        raise DependencyError(
            f"Dependency PR {reference.full_name}#{reference.number} has incomplete head metadata"
        )
    return {
        "selection": "pull_request",
        "pull_number": reference.number,
        "source_repository": source,
        "branch": branch,
        "sha": sha.lower(),
        "pull_url": f"https://github.com/{reference.full_name}/pull/{reference.number}",
    }


def resolve_branch(api: GitHubApi, reference: DependencyReference) -> dict:
    """Resolve a repository branch to its current commit SHA."""
    if reference.branch is None:
        raise DependencyError("Branch reference is missing its branch name")
    branch = get_json(
        api,
        reference.owner,
        reference.repository,
        f"branches/{quote(reference.branch, safe='')}",
    )
    commit = branch.get("commit", {})
    sha = commit.get("sha") if isinstance(commit, dict) else None
    if not isinstance(sha, str) or not SHA_PATTERN.fullmatch(sha):
        raise DependencyError(
            f"Branch {reference.full_name}@{reference.branch} returned an invalid SHA"
        )
    return {
        "selection": "branch",
        "source_repository": reference.full_name,
        "branch": reference.branch,
        "sha": sha.lower(),
        "branch_url": f"https://github.com/{reference.full_name}/tree/{quote(reference.branch, safe='/')}",
    }


def resolve_reference(api: GitHubApi, reference: DependencyReference) -> dict:
    """Resolve a branch or pull-request reference using its declared form."""
    return (
        resolve_pull(api, reference)
        if reference.number is not None
        else resolve_branch(api, reference)
    )


def get_manifest(
    api: GitHubApi | None,
    *,
    main_sha: str,
    main_pull_number: int | None = None,
    nightly_identifier: str = "",
    event_name: str = "",
    run_id: str = "",
    run_attempt: str = "",
    sleeper: Callable[[float], None] = time.sleep,
) -> dict:
    """Build the immutable manifest for the current workflow attempt."""
    if not SHA_PATTERN.fullmatch(main_sha):
        raise DependencyError("Workflow-selected main revision must be a SHA")
    references: list[DependencyReference] = []
    section = "not_applicable"
    if main_pull_number is not None:
        if api is None:
            raise DependencyError(
                "GitHub API client is required for pull request resolution"
            )
        main_pull = get_json(
            api,
            "DUNE-DAQ",
            "drunc",
            f"pulls/{main_pull_number}",
            sleeper=sleeper,
        )
        body = main_pull.get("body")
        if body is not None and not isinstance(body, str):
            raise DependencyError("Main pull request body must be text or null")
        body = body or ""
        references = parse_description(body)
        markers = {line.strip() for line in body.splitlines()}
        section = (
            "declared"
            if references
            else "empty"
            if markers & {START_MARKER, END_MARKER}
            else "markers_absent"
        )
    if references and api is None:
        raise DependencyError("GitHub API client is required for dependency resolution")
    dependencies = [
        {"target_repository": reference.full_name, **resolve_reference(api, reference)}
        for reference in references
    ]
    resolved_at = (
        datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
    )
    manifest = {
        "schema_version": 1,
        "resolved_at": resolved_at,
        "run_id": str(run_id),
        "run_attempt": str(run_attempt),
        "main": {
            "repository": MAIN_REPOSITORY,
            "selection": "workflow_selected",
            "revision_kind": "pull_request_merge"
            if event_name == "pull_request"
            else "push"
            if event_name == "push"
            else "workflow_selected",
            "sha": main_sha.lower(),
        },
        "nightly": {"identifier": nightly_identifier or None},
        "dependency_section": section,
        "dependencies": dependencies,
    }
    if main_pull_number is not None:
        manifest["main_pull_request"] = {
            "repository": MAIN_REPOSITORY,
            "number": main_pull_number,
        }
    return manifest


def pull_number_from_environment() -> int | None:
    """Read the current pull-request number from Actions event metadata."""
    value = os.environ.get("PR_NUMBER")
    if value:
        number = int(value)
        if number <= 0:
            raise DependencyError("PR_NUMBER must be positive")
        return number
    event_path = os.environ.get("GITHUB_EVENT_PATH")
    if not event_path:
        return None
    event = json.loads(Path(event_path).read_text(encoding="utf-8"))
    pull = event.get("pull_request") if isinstance(event, dict) else None
    number = pull.get("number") if isinstance(pull, dict) else None
    return (
        number
        if isinstance(number, int) and not isinstance(number, bool) and number > 0
        else None
    )


def main() -> int:
    """Resolve the current selection and write its JSON manifest."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    arguments = parser.parse_args()
    try:
        pull_number = pull_number_from_environment()
        manifest = get_manifest(
            GitHubApi.from_environment() if pull_number is not None else None,
            main_sha=os.environ.get("GITHUB_SHA", ""),
            main_pull_number=pull_number,
            nightly_identifier=os.environ.get("NIGHTLY_IDENTIFIER", ""),
            event_name=os.environ.get("GITHUB_EVENT_NAME", ""),
            run_id=os.environ.get("GITHUB_RUN_ID", ""),
            run_attempt=os.environ.get("GITHUB_RUN_ATTEMPT", ""),
        )
        arguments.output.parent.mkdir(parents=True, exist_ok=True)
        arguments.output.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    except (OSError, ValueError, json.JSONDecodeError, RoutingError, DependencyError) as error:
        try:
            append_summary(
                "### External dependency resolution failed\n\n"
                + html.escape(str(error), quote=False)
            )
        except OSError:
            pass
        print(f"Dependency resolution failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
