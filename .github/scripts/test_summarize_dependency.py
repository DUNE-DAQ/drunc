from __future__ import annotations

import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).parent))

from summarize_dependency import render  # noqa: E402


def test_render_lists_external_dependencies_and_escapes_cells() -> None:
    summary = render(
        {
            "resolved_at": "2026-12-15T12:00:00Z",
            "run_id": "10",
            "run_attempt": "2",
            "main": {"revision_kind": "pull_request_merge", "sha": "a" * 40},
            "dependencies": [
                {
                    "target_repository": "DUNE-DAQ/daqsystemtest",
                    "selection": "pull_request",
                    "pull_number": 7,
                    "pull_url": "https://github.com/DUNE-DAQ/daqsystemtest/pull/7",
                    "source_repository": "fork-owner/daq|systemtest",
                    "branch": "feature`fast",
                    "sha": "b" * 40,
                }
            ],
        }
    )

    assert "DUNE-DAQ/daqsystemtest" in summary
    assert "PR #7" in summary
    assert "fork-owner/daq\\|systemtest" in summary
    assert "feature\\`fast" in summary
    assert "b" * 40 in summary
