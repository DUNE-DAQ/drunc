"""
Tests for the backend-independent logic in ProcessLifetimeManager, using an
in-memory fake (no SSH needed).
"""

import threading
from types import SimpleNamespace
from typing import Dict, List, Optional

from druncschema.process_manager_pb2 import BootRequest

from drunc.process_manager.configuration import PROCESS_SHUTDOWN_ORDERING
from drunc.processes.exit_status import ExitStatus
from drunc.processes.process_lifetime_manager import (
    ProcessLifetimeManager,
    RemotePidResult,
)
from drunc.processes.ssh_exit_status import SSHExitStatus, SSHExitStatusSource


class _FakeBackend:
    """
    In-memory implementation of the backend-specific methods.

    Records kill_process calls; process roles are given up front.
    """

    def __init__(
        self,
        roles: Optional[Dict[str, Optional[str]]] = None,
        failing: tuple = (),
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.roles = roles or {}
        self.failing = set(failing)
        self.kill_order: List[str] = []
        self.kill_timeouts: Dict[str, float] = {}
        self._lock = threading.Lock()

    def get_process_role(self, uuid: str) -> Optional[str]:
        return self.roles.get(uuid)

    def kill_process(
        self,
        uuid: str,
        timeout: float = ProcessLifetimeManager.DEFAULT_TIMEOUT_FOR_KILLING_PROCESS,
    ) -> Optional[ExitStatus]:
        with self._lock:
            self.kill_order.append(uuid)
            self.kill_timeouts[uuid] = timeout
        if uuid in self.failing:
            raise RuntimeError(f"cannot kill {uuid}")
        return SSHExitStatus(SSHExitStatusSource.MANUAL_KILL_THROUGH_REMOTE_PID, 0)

    def get_active_process_keys(self) -> List[str]:
        return list(self.roles)

    def start_process(self, uuid: str, boot_request: BootRequest) -> None:
        raise NotImplementedError

    def is_process_alive(self, uuid: str) -> bool:
        return uuid not in self.kill_order

    def pop_early_exit_status(self, uuid: str) -> Optional[ExitStatus]:
        return None

    def crash_process(self, uuid: str, signal: str = "KILL") -> None:
        raise NotImplementedError

    def kill_all_processes(
        self, process_timeouts: Optional[Dict[str, float]] = None
    ) -> Dict[str, Optional[ExitStatus]]:
        return self.kill_processes(self.get_active_process_keys(), process_timeouts)

    def get_process_stdout(self, uuid: str) -> Optional[str]:
        return None

    def get_process_stderr(self, uuid: str) -> Optional[str]:
        return None

    def get_remote_pid(self, uuid: str) -> RemotePidResult:
        return RemotePidResult(reason=RemotePidResult.NOT_APPLICABLE)


class FakeLifetimeManager(_FakeBackend, ProcessLifetimeManager):
    def read_logs(self, uuid: str, num_lines: int = 100) -> List[str]:
        return []


def test_kill_processes_follows_shutdown_ordering():
    # One process per role, listed in reverse shutdown order.
    roles = {f"uuid-{role}": role for role in reversed(PROCESS_SHUTDOWN_ORDERING)}
    manager = FakeLifetimeManager(roles)

    exit_statuses = manager.kill_processes(list(roles))

    assert manager.kill_order == [f"uuid-{role}" for role in PROCESS_SHUTDOWN_ORDERING]
    assert set(exit_statuses) == set(roles)
    assert all(status is not None for status in exit_statuses.values())


def test_kill_processes_kills_processes_without_role_last():
    manager = FakeLifetimeManager(
        {"no-role": None, "app": "application", "root": "root-controller"}
    )

    exit_statuses = manager.kill_processes(["no-role", "app", "root"])

    assert manager.kill_order == ["app", "root", "no-role"]
    assert set(exit_statuses) == {"no-role", "app", "root"}


def test_kill_processes_applies_default_and_custom_timeouts():
    manager = FakeLifetimeManager({"a": "application", "b": "application"})

    manager.kill_processes(["a", "b"], process_timeouts={"a": 3.0})

    assert manager.kill_timeouts == {
        "a": 3.0,
        "b": ProcessLifetimeManager.DEFAULT_TIMEOUT_FOR_KILLING_PROCESS,
    }


def test_kill_processes_reports_none_when_kill_raises():
    manager = FakeLifetimeManager(
        {"ok": "application", "bad": "application", "bad-no-role": None},
        failing=("bad", "bad-no-role"),
    )

    exit_statuses = manager.kill_processes(["ok", "bad", "bad-no-role"])

    assert exit_statuses["ok"] is not None
    assert exit_statuses["bad"] is None
    assert exit_statuses["bad-no-role"] is None


def test_kill_processes_with_no_uuids_kills_nothing():
    manager = FakeLifetimeManager({"a": "application"})

    assert manager.kill_processes([]) == {}
    assert manager.kill_order == []


def test_kill_processes_by_role_only_kills_matching_role():
    manager = FakeLifetimeManager(
        {"app1": "application", "app2": "application", "ctrl": "root-controller"}
    )

    exit_statuses = manager.kill_processes_by_role(
        "application", ["app1", "app2", "ctrl"]
    )

    assert set(exit_statuses) == {"app1", "app2"}
    assert sorted(manager.kill_order) == ["app1", "app2"]


def test_from_configuration_passes_logger_and_callback():
    def callback(uuid, exit_status, exception):
        pass

    configuration = SimpleNamespace(settings=None)
    manager = FakeLifetimeManager.from_configuration(
        configuration, on_process_exit=callback
    )

    assert isinstance(manager, FakeLifetimeManager)
    assert manager._on_process_exit is callback
