# Resolve dependencies before conditional test builds

## Summary

Resolve and summarize external dependencies before the build workflow, including for draft pull requests, then feed the exact manifest into non-draft nightly generation.

## Changes

- Make dependency resolution the first job in `testing.yml`.
- Run it for pull request events, including drafts.
- Write the selected external dependencies to the Actions job summary.
- Upload one immutable dependency manifest for the workflow attempt.
- Make release-tarball generation depend on that resolution job.
- Skip release-tarball generation while the pull request is draft.
- Download and consume the same manifest in the nightly setup job.
- Add generic manifest-driven checkout and source detection for external dependencies.
- Keep unselected dependencies supplied by the nightly.

## Validation

Compilation, YAML parsing, workflow checks, diff checks, and summary escaping checks passed. Pytest was unavailable locally.

## Stack

Base: PR 2, head `5614b80a`

PR head: `782df108`

## Non-goals

- No build triggered by editing a pull request description.
- No automatic dependency pull request update trigger.
- No full-workflow rerun command.
