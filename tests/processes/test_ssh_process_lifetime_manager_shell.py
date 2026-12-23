import getpass
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from drunc.process_manager.ssh_process_manager_settings import SSHProcessManagerSettings
from drunc.processes.ssh_process_lifetime_manager_shell import (
    SSHProcessLifetimeManagerShell,
)
from tests.processes.test_ssh_process_lifetime_manager_common import (
    boot_processes_and_kill_individually,
    boot_processes_and_terminate_all_different_role_deep_nested,
    boot_processes_and_terminate_all_different_role_flat,
    boot_processes_and_terminate_all_same_role,
)


def test_ssh_process_execution_directory_access_check_shell(
    tmp_path, ssh_manager_shell
):
    """The write-access preflight should work through the real SSH shell path."""

    platform = os.uname().sysname.lower()
    is_macos = "darwin" in platform
    env = os.environ.copy()
    env.pop("DISPLAY", None)
    ssh_arguments = ssh_manager_shell._build_ssh_arguments(
        "localhost", f"{getpass.getuser()}@localhost"
    )

    ssh_manager_shell._check_process_execution_directory_access(
        ssh_arguments, str(tmp_path), env, is_macos
    )

    assert not (tmp_path / ".write_test").exists()


def test_ssh_multi_process_lifecycle_shell(ssh_manager_shell):
    """
    Test lifecycle of 3 concurrent SSH processes using shell.

    Executes 3 processes via SSH, verifies log output, terminates all
    processes, and confirms complete cleanup.
    """
    boot_processes_and_kill_individually(ssh_manager_shell, Path(__file__))


def test_ssh_terminate_all_same_role_shell(ssh_manager_shell):
    """
    Test batch termination of processes sharing the same role using shell.

    Executes 3 processes with identical roles via SSH, verifies log output,
    terminates all processes simultaneously, and confirms complete cleanup.
    """
    boot_processes_and_terminate_all_same_role(ssh_manager_shell, Path(__file__))


def test_ssh_terminate_all_different_role_flat_shell(
    ssh_manager_shell, process_configs_flat
):
    """
    Test priority-based termination of processes with different roles (flat) using shell.

    Executes processes with varying role priorities via SSH, verifies log output,
    terminates all processes using role-based shutdown, verifies termination order,
    and confirms complete cleanup.
    """
    boot_processes_and_terminate_all_different_role_flat(
        ssh_manager_shell, Path(__file__), process_configs_flat
    )


def test_ssh_terminate_all_different_role_deep_nested_shell(
    ssh_manager_shell, process_configs_deep_nested
):
    """
    Test role classification and priority-based termination for deeply nested processes.

    Exercises role classification for applications at arbitrary depth under "0." prefix,
    and verifies they terminate before infrastructure-applications processes.
    """
    boot_processes_and_terminate_all_different_role_deep_nested(
        ssh_manager_shell, Path(__file__), process_configs_deep_nested
    )


@pytest.fixture
def shell_manager_reading_fake_logs(monkeypatch):
    """A shell manager whose read_log_file records its calls instead of using SSH."""
    manager = SSHProcessLifetimeManagerShell()
    manager.read_log_file_calls = []

    def fake_read_log_file(hostname, user, log_file, num_lines=100):
        manager.read_log_file_calls.append((hostname, user, log_file, num_lines))
        return [f"{log_file} line"]

    monkeypatch.setattr(manager, "read_log_file", fake_read_log_file)
    return manager


def test_read_logs_uses_recorded_location_shell(shell_manager_reading_fake_logs):
    manager = shell_manager_reading_fake_logs
    manager._record_log_location("p1", "host1", "alice", "/logs/p1.log")

    assert manager.read_logs("p1", num_lines=20) == ["/logs/p1.log line"]
    assert manager.read_log_file_calls == [("host1", "alice", "/logs/p1.log", 20)]


def test_read_logs_uses_latest_recorded_location_shell(
    shell_manager_reading_fake_logs,
):
    # The SSH process manager retries a boot on each allowed host in turn.
    manager = shell_manager_reading_fake_logs
    manager._record_log_location("p1", "host1", "alice", "/logs/p1.log")
    manager._record_log_location("p1", "host2", "alice", "/logs/p1.log")

    manager.read_logs("p1")

    assert manager.read_log_file_calls == [("host2", "alice", "/logs/p1.log", 100)]


def test_read_logs_for_unknown_process_returns_error_line_shell(
    shell_manager_reading_fake_logs,
):
    manager = shell_manager_reading_fake_logs

    lines = manager.read_logs("missing")

    assert len(lines) == 1
    assert lines[0].startswith("Could not retrieve logs:")
    assert manager.read_log_file_calls == []


@pytest.mark.parametrize(
    "disable_host_key_check, disable_localhost_host_key_check",
    [(False, False), (True, False), (False, True)],
)
def test_from_configuration_reads_host_key_options_shell(
    disable_host_key_check, disable_localhost_host_key_check
):
    configuration = SimpleNamespace(
        settings=SSHProcessManagerSettings(
            disable_host_key_check=disable_host_key_check,
            disable_localhost_host_key_check=disable_localhost_host_key_check,
        )
    )

    manager = SSHProcessLifetimeManagerShell.from_configuration(configuration)

    assert isinstance(manager, SSHProcessLifetimeManagerShell)
    assert manager.disable_host_key_check is disable_host_key_check
    assert manager.disable_localhost_host_key_check is disable_localhost_host_key_check


def test_from_configuration_without_ssh_settings_shell():
    manager = SSHProcessLifetimeManagerShell.from_configuration(
        SimpleNamespace(settings=None)
    )

    assert manager.disable_host_key_check is False
    assert manager.disable_localhost_host_key_check is False
