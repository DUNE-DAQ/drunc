"""
Tests for the SSH exit status interpretation.
"""

import pytest

from drunc.processes.ssh_exit_status import SSHExitStatus, SSHExitStatusSource


@pytest.mark.parametrize(
    "source, raw_exit_code, expected_reported, expected_fragment",
    [
        (
            SSHExitStatusSource.CLIENT_MONITORING,
            255,
            None,
            "was terminated unexpectedly with SIGQUIT on the SSH client",
        ),
        (
            SSHExitStatusSource.CLIENT_MONITORING,
            -9,
            None,
            "was terminated unexpectedly by a SIGKILL to the SSH client",
        ),
        (
            SSHExitStatusSource.CLIENT_MONITORING,
            3,
            3,
            "unusual SSH client exit code of 3",
        ),
        (
            SSHExitStatusSource.REMOTE_MONITORING,
            137,
            None,
            "by a SIGKILL (error code 128 + 9)",
        ),
        (
            SSHExitStatusSource.REMOTE_MONITORING,
            0,
            0,
            "was terminated unexpectedly through the remote pid",
        ),
        (
            SSHExitStatusSource.MANUAL_KILL_THROUGH_SSH_CLIENT,
            -9,
            None,
            "was terminated with a SIGKILL by the process manager through the SSH client",
        ),
        (
            SSHExitStatusSource.MANUAL_KILL_THROUGH_REMOTE_PID,
            0,
            0,
            "was terminated by the process manager through the remote pid",
        ),
    ],
)
def test_ssh_exit_status_interpretation(
    source, raw_exit_code, expected_reported, expected_fragment
):
    status = SSHExitStatus(source, raw_exit_code)

    assert status.get_source() is source
    assert status.get_raw_exit_code() == raw_exit_code
    assert status.get_reported_exit_code() == expected_reported
    assert expected_fragment in status.get_process_manager_log_message(
        "app", "session", "user"
    )


def test_ssh_exit_status_with_undetermined_exit_code():
    status = SSHExitStatus(SSHExitStatusSource.REMOTE_MONITORING, None)

    assert status.get_reported_exit_code() is None
    message = status.get_process_manager_log_message("app", "session", "user")
    assert "exit state could not be determined" in message
    assert "Reported exit code: N/A" in message


def test_ssh_exit_status_repr():
    status = SSHExitStatus(SSHExitStatusSource.REMOTE_MONITORING, 137)

    assert repr(status) == (
        "SSHExitStatus(source='remote_monitoring', raw_exit_code=137, "
        "reported_exit_code=None)"
    )
