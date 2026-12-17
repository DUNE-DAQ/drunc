# Description

Closes #_ISSUE NUMBER_

_WHAT DOES THIS PR CHANGE - ONE LINE._


_DOCUMENT THE CHANGE BELOW OR DELETE IT_

The relevant changes in the user workflow have been documented _here_ (link URL)

<!-- _Reminder - the general practice is to discuss plans for large development topics at RC technical meetings prior to developpment, to not waste developer effort. This will be further discussed at CCM/SWIT meetings if relevant._ -->

## Type of change

___DELETE THOSE THAT DONT APPLY___

- New feature / enhancement
- Optimization
- Bug fix
- Breaking change
- Documentation

## Dependency PRs for CI

List one dependency per bullet between these markers. Use `DUNE-DAQ/repository@branch`,
`DUNE-DAQ/repository#123`, or a full HTTPS GitHub pull request URL. Leave the block
empty when no external dependency override is needed; all other dependencies use
the nightly version.

<!-- dependency-prs:start:v1 -->
<!-- dependency-prs:end:v1 -->

Dependency selection is resolved before the build. Draft pull requests show the
selected external dependencies in the Actions summary but do not build a nightly.
To refresh a completed workflow, comment `/rerun-integration-tests` on the PR.

## Change log

_WHAT HAS CHANGED._

## Suggested manual testing checklist 

_LIST COMMANDS TO DEMONSTRATE CHANGE_


## Checklist prior to "Ready for Review"

_CHOOSE ONE AND COMPLETE ALL STEPS_

<details>

<summary>
Documentation only
</summary>

- [ ] Testing skipped as there are no core code changes in this PR, this only relates to documentation/CI workflows

</details>


<details>

<summary>
Code changes
</summary>

Delete inside bullets which doesn't appl, and fill in those in bold italics

- [ ] Tests ran on: **_WHAT HOSTNAME_** from release **_RELEASE_NAME_**
- [ ] Unit test passed:
  - With relevant marker **_INSERT MAKER NAME HERE_**
  - Relying on the CI workflow
- [ ] Integration test passed
  - Only `daqsystemtest_integtest_bundle.sh -k minimal_system_quick_test.py`
  - Full `daqsystemtest_integtest_bundle.sh`
  - Drunc integration test `dunedaq_integtest_bundle.sh -r drunc`
- [ ] Code is clearly commented.
- [ ] New unit tests have been added, or is documented in # _ISSUE NUMBER_

</details>


