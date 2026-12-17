# Finalize dependency workflow documentation and hardening

## Summary

Close the remaining contract, security, diagnostics, and source-detection gaps for the dependency-aware nightly workflow.

## Changes

- Document the no-registry dependency policy.
- Finalize the PR template for branch and pull-request references.
- Document nightly defaults and source-tree package detection.
- Add setup-helper tests for Python and source-only packages.
- Validate checkout SHAs and convert checkout failures into actionable setup errors.
- Report resolver failures in the Actions summary even when manifest generation fails.
- Document draft summaries, reruns, artifact reuse, and lifecycle behavior.

## Validation

Compilation, YAML parsing, cached diff checks, template marker checks, and direct source-detection, summary, and failure-reporting smoke tests passed. Pytest was unavailable locally.

## Stack

Base: PR 4, head `1db2c67e`

PR head: `3a5c0e6f`

## Non-goals

- No additional dependency-triggered builds.
- No arbitrary install commands from pull-request text.
- No package registry reintroduction.
