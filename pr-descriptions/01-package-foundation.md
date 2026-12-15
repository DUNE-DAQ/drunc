# Add source-aware generic package setup

## Summary

Add reusable nightly setup primitives that detect how an explicitly selected repository should be installed from its own source tree.

## Changes

- Create and initialize the nightly workarea.
- Check out an immutable repository revision.
- Detect Python packages by the presence of `pyproject.toml` or `setup.py`.
- Place Python packages under `pythoncode/<repository>`.
- Install Python packages with `python -m pip install -e '.[dev]'`.
- Place non-Python source packages under `sourcecode/<repository>`.
- Remove stale copies only after validating their paths inside the workarea.
- Keep the workflow-selected `drunc` checkout supported by the same action.

## Validation

YAML parsing, shell syntax, and diff checks passed.

## Stack

Base: shared develop merge base

PR head: `ac77113c`

## Non-goals

- No dependency description parsing.
- No GitHub API calls.
- No workflow summary or rerun behavior.
