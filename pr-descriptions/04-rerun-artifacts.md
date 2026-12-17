# Add rerun-safe dependency workflow lifecycle

## Summary

Make workflow artifacts specific to the setup attempt and provide an explicit command to rerun the complete integration-test workflow.

## Changes

- Give each generated nightly environment a unique run-and-attempt artifact name.
- Pass the exact artifact identity to every downstream test job.
- Prevent test jobs from accidentally consuming an older environment artifact.
- Add `/rerun-integration-tests` handling for human pull-request comments.
- Match reruns to the current pull-request head.
- Rerun the latest completed `testing.yml` run for that head.
- Skip embedded command text, draft pull requests, active runs, and stale-head matches.
- Use scoped read and Actions write permissions.

## Validation

Python compilation, workflow YAML parsing, diff checks, and four fake-API rerun tests passed. Pytest was unavailable locally.

## Stack

Base: PR 3, head `85aed6e4`

PR head: `1db2c67e`

## Non-goals

- No build triggered by editing a PR description.
- No dependency pull-request update trigger.
- No reviewer-checklist retry behavior.
