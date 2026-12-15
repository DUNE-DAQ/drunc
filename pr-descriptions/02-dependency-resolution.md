# Add clear dependency PR resolver

## Summary

Resolve explicit external dependency branches and pull requests without a package registry.

## Changes

- Rename the resolver to `get_dependency_pr.py`.
- Accept `DUNE-DAQ/repository@branch` references.
- Continue accepting shorthand and full GitHub pull request references.
- Allow any repository in the `DUNE-DAQ` organization.
- Protect `DUNE-DAQ/drunc` from dependency overrides.
- Resolve branch references to their current commit SHA.
- Resolve pull requests to their base, head repository, branch, and SHA.
- Preserve the workflow-selected main `drunc` revision.
- Emit a manifest containing only explicitly selected external dependencies.
- Add focused parser and resolver tests.

## Validation

Compilation, diff checks, parser checks, and fake-API resolver smoke tests passed.

## Stack

Base: PR 1, head `ac77113c`

PR head: `5614b80a`

## Non-goals

- No package checkout or installation orchestration.
- No automatic dependency-triggered builds.
- No arbitrary commands from pull request text.
