"""
Exit status interpretation for the SSH process lifetime managers.
"""

from enum import Enum
from typing import Optional, assert_never

from drunc.processes.exit_status import ExitStatus


class SSHExitStatusSource(Enum):
    CLIENT_MONITORING = "client_monitoring"
    REMOTE_MONITORING = "remote_monitoring"
    MANUAL_KILL_THROUGH_SSH_CLIENT = "manual_kill_through_ssh_client"
    MANUAL_KILL_THROUGH_REMOTE_PID = "manual_kill_through_remote_pid"


class SSHExitStatus(ExitStatus):
    """Exit status of a process started over SSH."""

    def __init__(
        self,
        source: SSHExitStatusSource,
        raw_exit_code: Optional[int],
    ) -> None:
        self._source = source
        super().__init__(raw_exit_code)

    def get_source(self) -> SSHExitStatusSource:
        return self._source

    def _interpret_exit_code(self) -> tuple[Optional[int], str]:
        match self._source:
            case SSHExitStatusSource.CLIENT_MONITORING:
                return self._interpret_client_monitoring()
            case SSHExitStatusSource.REMOTE_MONITORING:
                return self._interpret_remote_monitoring()
            case SSHExitStatusSource.MANUAL_KILL_THROUGH_SSH_CLIENT:
                return self._interpret_manual_kill_through_ssh_client()
            case SSHExitStatusSource.MANUAL_KILL_THROUGH_REMOTE_PID:
                return self._interpret_manual_kill_through_remote_pid()
            case _:
                assert_never(self._source)

    def _interpret_client_monitoring(self) -> tuple[Optional[int], str]:
        match self._raw_exit_code:
            case 255:
                return (
                    None,
                    "was terminated unexpectedly with SIGQUIT on the SSH client (SIGHUP on the server)",
                )
            case -9:
                return (
                    None,
                    "was terminated unexpectedly by a SIGKILL to the SSH client (SIGHUP on the server)",
                )
            case _:
                return (
                    self._raw_exit_code,
                    f"was terminated unexpectedly with unusual SSH client exit code of {self._raw_exit_code}",
                )

    def _interpret_remote_monitoring(self) -> tuple[Optional[int], str]:
        match self._raw_exit_code:
            case -9:
                return (
                    None,
                    "was terminated unexpectedly through the remote pid by a SIGKILL (error code -9)",
                )
            case 137:
                return (
                    None,
                    "was terminated unexpectedly through the remote pid by a SIGKILL (error code 128 + 9)",
                )
            case _:
                return (
                    self._raw_exit_code,
                    "was terminated unexpectedly through the remote pid",
                )

    def _interpret_manual_kill_through_ssh_client(self) -> tuple[Optional[int], str]:
        match self._raw_exit_code:
            case 255 | 0:
                return (
                    None,
                    "was terminated by the process manager through the SSH client",
                )
            case -9:
                return (
                    None,
                    "was terminated with a SIGKILL by the process manager through the SSH client",
                )
            case _:
                return (
                    self._raw_exit_code,
                    f"was terminated by the process manager through the SSH client with an unusual exit code of: {self._raw_exit_code}",
                )

    def _interpret_manual_kill_through_remote_pid(self) -> tuple[Optional[int], str]:
        return (
            self._raw_exit_code,
            "was terminated by the process manager through the remote pid",
        )
