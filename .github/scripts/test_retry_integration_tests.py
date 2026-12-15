from __future__ import annotations

import pathlib
import sys

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).parent))

from lib_github_api import RoutingError  # noqa: E402
from retry_integration_tests import request_rerun  # noqa: E402

HEAD_SHA = "a" * 40


def event(body: str = "/rerun-integration-tests") -> dict:
    return {
        "action": "created",
        "issue": {"number": 17, "pull_request": {"url": "https://example.test/pr/17"}},
        "comment": {"body": body, "user": {"type": "User"}},
    }


class FakeApi:
    def __init__(self, runs: list[dict]):
        self.runs = runs
        self.requests: list[tuple[str, str]] = []

    def request(self, method: str, path: str) -> object:
        self.requests.append((method, path))
        if path == "pulls/17":
            return {"state": "open", "draft": False, "head": {"sha": HEAD_SHA}}
        return {}

    def paginated(self, path: str, *, params: dict[str, str], collection_key: str) -> list[dict]:
        assert path == "actions/workflows/testing.yml/runs"
        assert params == {"event": "pull_request"}
        assert collection_key == "workflow_runs"
        return self.runs


def test_requests_latest_completed_current_head_run() -> None:
    api = FakeApi(
        [
            {
                "id": 100,
                "run_number": 1,
                "status": "completed",
                "event": "pull_request",
                "pull_requests": [{"number": 17, "head": {"sha": HEAD_SHA}}],
            },
            {
                "id": 200,
                "run_number": 2,
                "status": "completed",
                "event": "pull_request",
                "pull_requests": [{"number": 17, "head": {"sha": HEAD_SHA}}],
            },
        ]
    )
    assert request_rerun(api, event()) == "Full testing workflow rerun requested for run 200."
    assert api.requests == [("GET", "pulls/17"), ("POST", "actions/runs/200/rerun")]


def test_ignores_embedded_command_text() -> None:
    api = FakeApi([])
    assert request_rerun(api, event("please /rerun-integration-tests now")).startswith("Skipped:")
    assert api.requests == []


def test_requires_current_head_run() -> None:
    with pytest.raises(RoutingError, match="current head"):
        request_rerun(FakeApi([]), event())


def test_skips_active_current_head_run() -> None:
    api = FakeApi(
        [
            {
                "id": 100,
                "run_number": 1,
                "status": "in_progress",
                "event": "pull_request",
                "pull_requests": [{"number": 17, "head": {"sha": HEAD_SHA}}],
            }
        ]
    )
    assert request_rerun(api, event()).startswith("Skipped:")
    assert api.requests == [("GET", "pulls/17")]
