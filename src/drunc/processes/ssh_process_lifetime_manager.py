"""
Abstract base class for SSH-based process lifetime managers.

Adds the SSH-specific parts of the interface on top of ProcessLifetimeManager:
host key verification options, SSH host validation, killing through the SSH
client, and reading log files on the remote host.
"""

import logging
from abc import abstractmethod
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional, Self

from drunc.process_manager.configuration import ProcessManagerConfHandler
from drunc.process_manager.ssh_process_manager_settings import ssh_host_key_options
from drunc.processes.exit_status import ExitStatus
from drunc.processes.process_lifetime_manager import ProcessLifetimeManager


@dataclass(frozen=True)
class _LogLocation:
    hostname: str
    user: str
    log_file: str


class SSHProcessLifetimeManager(ProcessLifetimeManager):
    """
    Base class for lifetime managers that start processes on remote hosts over SSH.

    Implements read_logs() by remembering, per process, where its log file is.
    Subclasses must call _record_log_location() when starting a process.
    """

    def __init__(
        self,
        disable_host_key_check: bool = False,
        disable_localhost_host_key_check: bool = False,
        logger: Optional[logging.Logger] = None,
        on_process_exit: Optional[
            Callable[[str, Optional[ExitStatus], Optional[Exception]], None]
        ] = None,
    ) -> None:
        """
        Args:
            disable_host_key_check: Disable SSH host key verification for all hosts
            disable_localhost_host_key_check: Disable SSH host key verification for localhost
            logger: Logger instance for real-time output logging
            on_process_exit: Optional callback function(uuid, exit_status, exception) invoked when process exits
        """
        super().__init__(logger=logger, on_process_exit=on_process_exit)
        self.disable_host_key_check = disable_host_key_check
        self.disable_localhost_host_key_check = disable_localhost_host_key_check
        # Not cleared when a process is cleaned up, so logs of dead processes
        # can still be read.
        self._log_locations: Dict[str, _LogLocation] = {}

    @classmethod
    def from_configuration(
        cls,
        configuration: ProcessManagerConfHandler,
        logger: Optional[logging.Logger] = None,
        on_process_exit: Optional[
            Callable[[str, Optional[ExitStatus], Optional[Exception]], None]
        ] = None,
    ) -> Self:
        """Build the manager, reading the SSH host key options from the configuration."""
        return cls(
            **ssh_host_key_options(configuration),
            logger=logger,
            on_process_exit=on_process_exit,
        )

    def _record_log_location(
        self, uuid: str, hostname: str, user: str, log_file: str
    ) -> None:
        """Remember where the log file of a process is, for read_logs()."""
        self._log_locations[uuid] = _LogLocation(hostname, user, log_file)

    def read_logs(self, uuid: str, num_lines: int = 100) -> List[str]:
        """
        Read the last lines of a process's log file over SSH.

        Args:
            uuid: Process UUID
            num_lines: Number of lines to read from the end of the log file

        Returns:
            List of log lines
        """
        location = self._log_locations.get(uuid)
        if location is None:
            return [f"Could not retrieve logs: no log file recorded for process {uuid}"]
        return self.read_log_file(
            hostname=location.hostname,
            user=location.user,
            log_file=location.log_file,
            num_lines=num_lines,
        )

    @abstractmethod
    def read_log_file(
        self, hostname: str, user: str, log_file: str, num_lines: int = 100
    ) -> List[str]:
        """
        Read remote log file via SSH.

        Args:
            hostname: Target hostname
            user: SSH username
            log_file: Remote log file path
            num_lines: Number of lines to read from end of file

        Returns:
            List of log lines
        """
        pass

    @abstractmethod
    def validate_host_connection(
        self,
        host: str,
        auth_method: str,
        user: str,
    ) -> None:
        """
        Validate SSH connection to the specified host.

        Attempts to establish an SSH connection to the host and execute a
        simple command to verify connectivity.

        Args:
            host: Target hostname
            auth_method: Authentication method to use (implementation-specific)
            user: SSH username

        Raises:
            RuntimeError: If SSH connection or command execution fails
        """
        pass

    @abstractmethod
    def kill_process_without_metadata(
        self,
        uuid: str,
        signal_name: str = "KILL",
        as_manual_pm_kill: bool = True,
        timeout: float = ProcessLifetimeManager.DEFAULT_TIMEOUT_FOR_KILLING_PROCESS,
    ) -> Optional[ExitStatus]:
        """
        Terminate a process by signalling the local SSH client, without access
        to metadata or the remote PID. Generally this should only be used as a
        fallback or for testing purposes; kill_process should be preferred.

        Args:
            uuid: Process UUID to terminate.
            signal_name: Signal to send to the local SSH client process group
                (e.g. "KILL" or "QUIT"). Defaults to "KILL".
            as_manual_pm_kill: If True, classify as process-manager initiated kill.
                               If False, classify as external kill i.e. outside of process manager control
            timeout: Maximum time to wait for process termination in seconds.

        Returns:
            ExitStatus if termination state can be determined, None otherwise.
        """
        pass
