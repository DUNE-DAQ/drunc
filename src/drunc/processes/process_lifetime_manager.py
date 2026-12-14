"""
Abstract base class for process lifetime management.

Defines the backend-independent interface for managing process lifecycles,
including process startup, monitoring, termination, and output capture.
Backend-specific behaviour (e.g. SSH host key handling) belongs in
intermediate subclasses such as SSHProcessLifetimeManager.
"""

import logging
from abc import ABC, abstractmethod
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional, Self

from druncschema.process_manager_pb2 import BootRequest

from drunc.process_manager.configuration import (
    PROCESS_SHUTDOWN_ORDERING,
    ProcessManagerConfHandler,
)
from drunc.processes.connection_utils import wait_for
from drunc.processes.exit_status import ExitStatus
from drunc.utils.utils import get_logger


@dataclass
class RemotePidResult:
    """
    Result of a remote PID query.

    Either ``pid`` is set (success) or ``reason`` explains why it is unavailable.
    Backends with no meaningful host PID (e.g. containers) return
    ``reason=NOT_APPLICABLE``.
    """

    NOT_APPLICABLE = "not applicable"

    pid: Optional[int] = None
    reason: Optional[str] = None

    @property
    def successful(self) -> bool:
        return self.pid is not None


class ProcessLifetimeManager(ABC):
    """
    Abstract base class for process lifetime management.

    Provides a common interface for starting, monitoring, and terminating
    processes. Concrete implementations use different backends
    (e.g. SSH via the sh library or Paramiko).
    """

    # The maximum amount of time to wait for a process to die after kill is called
    # before it is considered an error.
    DEFAULT_TIMEOUT_FOR_KILLING_PROCESS = 10.0  # seconds
    # Interval to wait between checking if a process is dead after kill is called.
    KILLING_PROCESS_POLL_INTERVAL = 0.1  # seconds
    # Interval to wait before concluding metadata file writing failed on remote host.
    DEFAULT_TIMEOUT_FOR_READING_METADATA = 5.0  # seconds

    def __init__(
        self,
        logger: Optional[logging.Logger] = None,
        on_process_exit: Optional[
            Callable[[str, Optional[ExitStatus], Optional[Exception]], None]
        ] = None,
    ) -> None:
        """
        Common constructor for all lifetime managers.

        Args:
            logger: Logger instance for real-time output logging
            on_process_exit: Optional callback function(uuid, exit_status, exception) invoked when process exits
        """
        self.log = logger if logger else get_logger(type(self).__name__)
        self._on_process_exit = on_process_exit

    @classmethod
    def from_configuration(
        cls,
        configuration: ProcessManagerConfHandler,
        logger: Optional[logging.Logger] = None,
        on_process_exit: Optional[
            Callable[[str, Optional[ExitStatus], Optional[Exception]], None]
        ] = None,
    ) -> Self:
        """
        Build a lifetime manager from the process manager configuration.

        The process manager calls this rather than the constructor, so that
        backend-specific settings (e.g. SSH host key options) are read by the
        backend and not by the process manager. Backends with settings should
        override this; the default ignores the configuration.

        Args:
            configuration: Process manager configuration
            logger: Logger instance for real-time output logging
            on_process_exit: Optional callback function(uuid, exit_status, exception) invoked when process exits
        """
        return cls(logger=logger, on_process_exit=on_process_exit)

    def shutdown(self) -> None:
        """
        Release any resources held by the lifetime manager.

        At the time of writing, there are no resources that need explicit release.

        Args:
            None

        Returns:
            None
        """
        return

    def wait_for_process_to_die(
        self,
        uuid: str,
        timeout: float,
        logger: Optional[logging.Logger] = None,
    ) -> bool:
        """
        Wait for a process to terminate within a timeout period.

        Args:
            uuid: Process UUID to monitor

        Returns:
            True if process terminated within timeout, False otherwise
        """
        if logger is not None:
            logger.debug(f"Waiting for process with uuid: {uuid} to terminate...")
        result = wait_for(
            condition=lambda: self.is_process_alive(uuid),
            expected_value=False,
            timeout=timeout,
            poll_interval=self.KILLING_PROCESS_POLL_INTERVAL,
            logger=logger,
        )

        return result == False

    @abstractmethod
    def get_active_process_keys(self) -> List[str]:
        """
        Get list of active process UUIDs.

        Returns:
            List of active process UUID strings
        """
        pass

    @abstractmethod
    def start_process(self, uuid: str, boot_request: BootRequest) -> None:
        """
        Start a process using the boot request configuration.

        Args:
            uuid: Unique identifier for this process
            boot_request: BootRequest containing process configuration, metadata,
                        environment variables, and execution parameters

        Raises:
            RuntimeError: If the process could not be started
        """
        pass

    @abstractmethod
    def is_process_alive(self, uuid: str) -> bool:
        """
        Check if process is alive.

        Args:
            uuid: Process UUID to check

        Returns:
            True if process is alive, False otherwise
        """
        pass

    @abstractmethod
    def get_process_role(self, uuid: str) -> Optional[str]:
        """
        Return the shutdown role of a process (one of PROCESS_SHUTDOWN_ORDERING).

        Used by kill_processes() to order shutdown.

        Args:
            uuid: Process UUID

        Returns:
            The process role, or None if it is not (yet) known
        """
        pass

    @abstractmethod
    def pop_early_exit_status(self, uuid: str) -> Optional[ExitStatus]:
        """
        If a process was killed before kill_process was called. This method
        retrieves and removes the exit status from internal storage. Otherwise
        it will return None.

        Args:
            uuid: Process UUID

        Returns:
            ExitStatus if process is dead, None if still running or not found
        """
        pass

    @abstractmethod
    def kill_process(
        self, uuid: str, timeout: float = DEFAULT_TIMEOUT_FOR_KILLING_PROCESS
    ) -> Optional[ExitStatus]:
        """
        Kill a process and clean up associated resources upon successful termination.
        Requests graceful termination of the process and waits for it to die.
        Safe to call multiple times - subsequent calls will have no effect if
        resources have already been cleaned up.

        Args:
            uuid: Process UUID to terminate
            timeout: Timeout for graceful termination in seconds

        Returns:
                    the interpreted exit status of the process if it was able to be determined
                    (None otherwise).

        """
        pass

    @abstractmethod
    def crash_process(self, uuid: str, signal: str = "KILL") -> None:
        """
        Simulate a process crash by sending a signal without performing any cleanup.

        Unlike kill_process, this method only sends the signal to the process
        without waiting for termination or cleaning up associated resources
        (internal tracking structures, etc.). This is intended for
        testing failure scenarios where the process manager should observe an
        unexpected process death.

        Args:
            uuid: Process UUID to crash
            signal: Signal to send to simulate crash
        """
        pass

    def kill_processes(
        self, uuids: List[str], process_timeouts: Optional[Dict[str, float]] = None
    ) -> Dict[str, Optional[ExitStatus]]:
        """
        Kill multiple processes by their UUIDs in role-based shutdown order.

        Executes a staged shutdown following PROCESS_SHUTDOWN_ORDERING. Processes
        within each role are terminated asynchronously. After all roles complete,
        any remaining processes (e.g. with unknown role) are killed asynchronously
        as a fallback.

        Args:
            uuids: List of process UUIDs to terminate
            process_timeouts: Dictionary mapping process UUIDs to timeout values
                            in seconds for graceful termination. Uses default
                            timeout for unmapped UUIDs.

        Returns:
            Dictionary mapping process UUIDs to their exit statuses. None indicates
            exit code could not be determined.
        """
        if not uuids:
            self.log.debug("No processes to kill")
            return {}

        if process_timeouts is None:
            process_timeouts = {}

        # Ensure all UUIDs have timeout values
        for uuid in uuids:
            if uuid not in process_timeouts:
                process_timeouts[uuid] = self.DEFAULT_TIMEOUT_FOR_KILLING_PROCESS

        all_exit_statuses: Dict[str, Optional[ExitStatus]] = {}
        killed_uuids: set[str] = set()

        # Execute role-based shutdown in stages
        for role in PROCESS_SHUTDOWN_ORDERING:
            uuids_in_role = [
                uuid for uuid in uuids if self.get_process_role(uuid) == role
            ]

            # Match k8s PM behavior: if role is absent, do not log/start/end a stage.
            if not uuids_in_role:
                continue

            self.log.info(
                f"--- Termination of role '{role}' ({len(uuids_in_role)} process(es)) ---"
            )
            role_exit_statuses = self.kill_processes_by_role(
                role, uuids, process_timeouts=process_timeouts
            )
            all_exit_statuses.update(role_exit_statuses)
            killed_uuids.update(role_exit_statuses.keys())

            if role_exit_statuses:
                self.log.info(f"--- Shutdown stage: Role '{role}' complete ---")

        # Identify processes not killed during role-based shutdown
        remaining_uuids = [uuid for uuid in uuids if uuid not in killed_uuids]

        if remaining_uuids:
            self.log.info(
                f"Fallback: Killing {len(remaining_uuids)} process(es) without "
                f"role metadata asynchronously"
            )
            all_exit_statuses.update(
                self._kill_processes_concurrently(
                    remaining_uuids, process_timeouts, context="fallback termination"
                )
            )

        return all_exit_statuses

    @abstractmethod
    def kill_all_processes(
        self, process_timeouts: Optional[Dict[str, float]] = None
    ) -> Dict[str, Optional[ExitStatus]]:
        """
        Kill all managed processes and clean up resources.

        Iterates through all active processes, terminates them, and cleans up
        associated resources.

        Args:
            process_timeouts: Dictionary mapping process UUIDs to their respective timeouts for graceful termination in seconds
                              If not specified a default timeout will be used for all processes.

        Returns:
            Dictionary mapping process UUIDs to their exit statuses (None if not determined)
        """
        pass

    def kill_processes_by_role(
        self,
        role: str,
        candidate_uuids: List[str],
        process_timeouts: Optional[Dict[str, float]] = None,
    ) -> Dict[str, Optional[ExitStatus]]:
        """
        Kill all processes with the specified role from candidate UUID list.

        Filters candidate UUIDs by get_process_role() and terminates matching
        processes asynchronously for parallel shutdown within the role.

        Args:
            role: Process role to match (e.g., "application", "controller")
            candidate_uuids: List of process UUIDs to filter and potentially terminate
            process_timeouts: Dictionary mapping process UUIDs to timeout values
                            in seconds. Uses default timeout for unmapped UUIDs.

        Returns:
            Dictionary mapping terminated process UUIDs to their exit statuses.
            Only includes processes matching the specified role.
        """
        self.log.debug(f"process_timeouts: {process_timeouts}")
        if process_timeouts is None:
            process_timeouts = {}

        uuids_to_kill = []
        for uuid in candidate_uuids:
            if self.get_process_role(uuid) != role:
                continue
            uuids_to_kill.append(uuid)
            process_timeouts.setdefault(uuid, self.DEFAULT_TIMEOUT_FOR_KILLING_PROCESS)

        if not uuids_to_kill:
            return {}

        self.log.info(f"Killing {len(uuids_to_kill)} process(es) with role '{role}'")

        return self._kill_processes_concurrently(
            uuids_to_kill,
            process_timeouts,
            context=f"termination with role '{role}'",
        )

    def _kill_processes_concurrently(
        self,
        uuids: List[str],
        process_timeouts: Dict[str, float],
        context: str,
    ) -> Dict[str, Optional[ExitStatus]]:
        """
        Call kill_process() for every UUID in parallel and collect the results.

        Args:
            uuids: Process UUIDs to terminate (non-empty)
            process_timeouts: Timeout in seconds for each UUID
            context: Description used in error messages

        Returns:
            Dictionary mapping process UUIDs to their exit statuses; None for
            processes whose kill_process() raised.
        """
        exit_statuses: Dict[str, Optional[ExitStatus]] = {}

        with ThreadPoolExecutor(max_workers=len(uuids)) as executor:
            future_to_uuid = {
                executor.submit(self.kill_process, uuid, process_timeouts[uuid]): uuid
                for uuid in uuids
            }

            for future in as_completed(future_to_uuid):
                uuid = future_to_uuid[future]
                try:
                    exit_statuses[uuid] = future.result()
                except Exception as e:
                    self.log.error(f"Error during {context} of process {uuid}: {e}")
                    exit_statuses[uuid] = None

        return exit_statuses

    @abstractmethod
    def get_process_stdout(self, uuid: str) -> Optional[str]:
        """
        Get stdout from process.

        Args:
            uuid: Process UUID

        Returns:
            Accumulated stdout content as string, None if not found
        """
        pass

    @abstractmethod
    def get_process_stderr(self, uuid: str) -> Optional[str]:
        """
        Get stderr from process.

        Args:
            uuid: Process UUID

        Returns:
            Accumulated stderr content as string, None if not found
        """
        pass

    @abstractmethod
    def read_logs(self, uuid: str, num_lines: int = 100) -> List[str]:
        """
        Read the last lines of a process's log.

        Must keep working after the process has died or been killed, so the
        process manager can still serve logs for dead processes.

        Args:
            uuid: Process UUID
            num_lines: Number of lines to read from the end of the log

        Returns:
            List of log lines. On failure, a list with a single line starting
            with "Could not retrieve logs:".
        """
        pass

    @abstractmethod
    def get_remote_pid(self, uuid: str) -> RemotePidResult:
        """
        Return the remote PID for the process, if available.

        Args:
            uuid: Process UUID to query.

        Returns:
            RemotePidResult with ``pid`` set on success, or ``reason`` describing
            why the PID is unavailable (e.g. ``"no metadata"`` when the metadata
            file has not yet been written by the remote shell wrapper, or
            ``RemotePidResult.NOT_APPLICABLE`` for backends without a host PID).
        """
        pass
