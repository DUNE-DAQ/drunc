# Dependency PRs for CI

The nightly version is used for every dependency unless the main pull request explicitly selects an external revision.

There is no package registry. Repository identity comes from the declaration, while package kind and installation behavior come from the checked-out source tree.

## References

Place one reference per bullet between the versioned markers:

```markdown
<!-- dependency-prs:start:v1 -->
- DUNE-DAQ/daqsystemtest@feature/fast-tests
- DUNE-DAQ/erskafka#123
<!-- dependency-prs:end:v1 -->
```

Accepted forms are:

- `DUNE-DAQ/repository@branch`
- `DUNE-DAQ/repository#123`
- `https://github.com/DUNE-DAQ/repository/pull/123`
- `[description](https://github.com/DUNE-DAQ/repository/pull/123)`
- `<https://github.com/DUNE-DAQ/repository/pull/123>`

Branches are resolved to their current commit SHA. Pull requests are resolved to their base repository, head repository, head branch, and head SHA. Fork heads are supported. The main repository, `DUNE-DAQ/drunc`, cannot be selected as an external dependency.

The section is parsed only between the exact markers. Blank lines are allowed, while nested bullets, trailing prose, duplicate repositories, invalid branch names, non-GitHub URLs, issue URLs, and pull-request subpages are rejected. If both markers are absent, there are no overrides for compatibility with older descriptions. An empty marked section also means no overrides.

## Package setup

An explicitly selected repository is checked out at its resolved SHA. CI checks the source tree:

- `pyproject.toml` or `setup.py`: place under `pythoncode/<repository>` and run `python -m pip install -e '.[dev]'`.
- Neither file: place under `sourcecode/<repository>` without Python installation.

All unselected dependencies remain supplied by the nightly. Package paths and install behavior are not controlled by pull request text.

## Workflow lifecycle

The first job in `testing.yml` resolves dependencies and writes the external dependency table to the Actions summary. This job also runs for draft pull requests. It uploads one manifest for the workflow attempt.

A non-draft pull request then downloads that exact manifest, creates the nightly workarea, and produces a uniquely named environment artifact. Downstream tests consume that artifact and do not resolve dependencies again.

Editing a PR description does not start a build. A qualifying commit, ready-for-review event, or `/rerun-integration-tests` command starts a workflow that resolves the current description and dependency heads again.

The rerun command selects the current PR head and requests a complete `testing.yml` rerun. It does not retry only the reviewer checklist job.

## Diagnostics

The summary and manifest identify the main workflow-selected SHA and every explicit external dependency, including source repository, branch, selection type, and resolved SHA. Malformed declarations, unavailable branches or PRs, invalid metadata, checkout failures, and SHA mismatches fail the setup rather than falling back to the nightly silently.
