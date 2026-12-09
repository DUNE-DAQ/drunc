from pathlib import Path
from unittest.mock import MagicMock, call, patch

import pytest
from click.testing import CliRunner
from druncschema.description_pb2 import Description
from druncschema.request_response_pb2 import ResponseFlag
from druncschema.session_manager_pb2 import (
    ActiveSession,
    AllActiveSessions,
    AllConfigKeys,
    ConfigKey,
    DeprovisionRCRequest,
    DeprovisionRCResponse,
    LoadSessionRequest,
    LoadSessionResponse,
    ProvisionRCRequest,
    ProvisionRCResponse,
)

from drunc.exceptions import DruncSetupException
from drunc.session_manager.interface.commands import load_session, terminate_session


def test_describe(
    session_manager, mock_request, mock_context, command_description_list, mock_logger
):
    response = session_manager.describe(mock_request, mock_context)
    mock_logger.debug.assert_any_call("Initialised session manager")

    assert isinstance(response, Description)
    assert response.name == "dummy_name"
    assert response.commands == command_description_list
    assert response.flag == ResponseFlag.EXECUTED_SUCCESSFULLY


def test_list_all_sessions(session_manager, mock_request, mock_context, mock_logger):
    mock_config = ConfigKey(
        file="dummy_config_file", session_id="dummy_config_session_id"
    )

    mock_session = ActiveSession(
        name="dummy_session", user="dummy_user", config_key=mock_config
    )

    session_manager._active_sessions = {mock_config.session_id: mock_session}
    response = session_manager.list_all_sessions(mock_request, mock_context)
    mock_logger.debug.assert_any_call(f"{response.name} running list_all_sessions")

    assert isinstance(response, AllActiveSessions)
    assert response.name == "dummy_name"
    assert response.active_sessions == [mock_session]
    assert response.flag == ResponseFlag.EXECUTED_SUCCESSFULLY


def test_list_all_configs_no_db_path(
    session_manager, mock_request, mock_context, mock_logger, monkeypatch
):
    """
    Test when the DUNEDAQ_DB_PATH environment variable is not set.
    """
    monkeypatch.delenv("DUNEDAQ_DB_PATH", raising=False)

    with pytest.raises(DruncSetupException) as excinfo:
        session_manager.list_all_configs(mock_request, mock_context)
    assert "DUNEDAQ_DB_PATH" in str(excinfo.value)

    # Verify that the logger logged the error
    mock_logger.error.assert_any_call("DUNEDAQ_DB_PATH not set")


def test_list_all_configs_no_files_found(
    session_manager, mock_request, mock_context, mock_logger, monkeypatch
):
    """
    Test when no configuration files are found in the database path.
    """
    monkeypatch.setenv("DUNEDAQ_DB_PATH", "valid_path/")

    with patch("pathlib.Path.rglob", return_value=[]):
        with pytest.raises(DruncSetupException) as excinfo:
            session_manager.list_all_configs(mock_request, mock_context)
        assert "Config files" in str(excinfo.value)

        mock_logger.error.assert_any_call("No configuration files found")


def test_list_all_configs_files_not_parsed(
    session_manager, mock_request, mock_context, mock_logger, monkeypatch
):
    """
    Test when configuration files are found but not parsed succesfully.
    """
    monkeypatch.setenv("DUNEDAQ_DB_PATH", "valid_path/")
    mock_files = [Path(f"mock_file_{i}.data.xml") for i in range(1, 4)]

    with patch("pathlib.Path.rglob", return_value=mock_files):
        with patch(
            "drunc.session_manager.session_manager.Configuration",
            side_effect=Exception("Config failed"),
        ):
            with pytest.raises(DruncSetupException) as excinfo:
                session_manager.list_all_configs(mock_request, mock_context)

            # Check that the exception contains the expected error message
            assert "Config files" in str(excinfo.value)


def test_list_all_configs_files_parsed(
    session_manager, mock_request, mock_context, mock_logger, monkeypatch
):
    """
    Test when configuration files are found and parsed successfully.
    """
    monkeypatch.setenv("DUNEDAQ_DB_PATH", "valid_path/")
    mock_files = [Path(f"mock_file_{i}.data.xml") for i in range(1, 4)]

    with patch("pathlib.Path.rglob", return_value=mock_files):
        mockConfiguration = MagicMock()
        mockConfiguration.get_dals.return_value = [
            MagicMock(id="session_1"),
            MagicMock(id="session_2"),
        ]

        expected_config_keys = [
            ConfigKey(file=f"mock_file_{i}.data.xml", session_id=f"session_{j}")
            for i in range(1, 4)
            for j in range(1, 3)
        ]

        with patch(
            "drunc.session_manager.session_manager.Configuration",
            return_value=mockConfiguration,
        ):
            response = session_manager.list_all_configs(mock_request, mock_context)

            assert isinstance(response, AllConfigKeys)
            assert response.name == "dummy_name"
            assert response.flag == ResponseFlag.EXECUTED_SUCCESSFULLY
            assert len(response.config_keys) == 6
            assert response.config_keys == expected_config_keys


def test_list_all_configs_dals_missing(
    session_manager, mock_request, mock_context, mock_logger, monkeypatch
):
    """
    Test when configuration files are found, but DALs are missing or invalid.
    """
    monkeypatch.setenv("DUNEDAQ_DB_PATH", "valid_path/")

    mock_files = [Path(f"mock_file_{i}.data.xml") for i in range(1, 4)]

    with patch("pathlib.Path.rglob", return_value=mock_files):
        mock_config = MagicMock()
        mock_config.get_dals.side_effect = Exception("DALs missing or invalid")

        with patch(
            "drunc.session_manager.session_manager.Configuration",
            return_value=mock_config,
        ):
            with pytest.raises(DruncSetupException) as excinfo:
                session_manager.list_all_configs(mock_request, mock_context)

            assert "Session DALs" in str(excinfo.value)

            mock_logger.error.assert_any_call(
                "Failed to get DALs from mock_file_1.data.xml: DALs missing or invalid"
            )


def test_load_session(session_manager, mock_context, mock_logger):
    """
    Test loading a session with a given configuration key.
    """
    session_file = "dummy_config_file"
    session_id = "dummy_config_session_id"
    session_name = "session_name"
    session_user = "session_user"

    mock_config = ConfigKey(file=session_file, session_id=session_id)
    mock_request = LoadSessionRequest(config_key=mock_config)

    response = session_manager.load_session(mock_request, mock_context)
    session = session_manager._active_sessions[session_id]
    mock_logger.debug.assert_any_call(f"{session_manager.name} running load_session")

    assert session.name == session_name
    assert session.user == session_user
    assert session.config_key == mock_config

    assert isinstance(response, LoadSessionResponse)
    assert response.session.name == session_name
    assert response.session.user == session_user
    assert response.session.config_key == mock_config


def test_load_session_duplicate_id(session_manager, mock_context):
    """
    Test loading a session with a duplicate session ID.
    """
    session_file = "dummy_config_file"
    session_id = "dummy_config_session_id"

    mock_config = ConfigKey(file=session_file, session_id=session_id)
    mock_request = LoadSessionRequest(config_key=mock_config)

    session_manager.load_session(mock_request, mock_context)
    with pytest.raises(DruncSetupException) as excinfo:
        session_manager.load_session(mock_request, mock_context)

    assert "Unable to load session" in str(excinfo.value)
    assert len(session_manager._active_sessions) == 1
    assert session_manager._active_sessions[session_id].config_key == mock_config


def test_provision_rc_saves_address(session_manager, mock_context, monkeypatch):
    session = ActiveSession(
        name="session_to_boot",
        user="dummy_user",
        config_key=ConfigKey(file="dummy_file", session_id="session_id"),
    )
    session_manager._active_sessions["session_id"] = session
    other_session = ActiveSession(
        name="session_to_boot",
        user="dummy_user",
        config_key=ConfigKey(file="dummy_file", session_id="other_id"),
    )
    session_manager._active_sessions["other_id"] = other_session
    monkeypatch.setattr(
        "drunc.process_manager.utils.get_rte_script", lambda: "/tmp/rte.sh"
    )
    monkeypatch.setattr(
        "drunc.session_manager.session_manager.find_free_port",
        lambda start, end: 50123,
    )
    monkeypatch.setattr(
        "drunc.session_manager.session_manager.socket.gethostname", lambda: "test-host"
    )
    lifetime_manager = MagicMock()
    monkeypatch.setattr(
        session_manager,
        "_get_run_control_lifetime_manager",
        lambda: lifetime_manager,
    )

    request = ProvisionRCRequest(session_id="session_id")
    response = session_manager.provision_rc(request, mock_context)
    assert isinstance(response, ProvisionRCResponse)

    assert session.run_control_address == "test-host:50123"
    assert not other_session.HasField("run_control_address")
    assert response.name == "session_to_boot"
    lifetime_manager.start_process.assert_called_once()
    process_uuid, boot_request = lifetime_manager.start_process.call_args.args
    assert process_uuid == session_manager._run_control_process_uuids["session_id"]
    assert boot_request.process_description.metadata.session == session.name
    assert boot_request.process_description.executable_and_arguments[-1].exec == (
        "drunc-run-control"
    )
    assert boot_request.process_description.executable_and_arguments[-1].args == [
        "50123"
    ]
    assert boot_request.process_restriction.allowed_hosts == ["localhost"]


def test_provision_rc_rejects_missing_session(session_manager, mock_context):
    request = ProvisionRCRequest(session_id="missing_session")

    with pytest.raises(DruncSetupException) as excinfo:
        session_manager.provision_rc(request, mock_context)
    assert "No active session with ID 'missing_session'" in excinfo.value.details


def test_load_session_command_boots_and_displays_session_address():
    driver = MagicMock()
    driver.list_all_sessions.return_value = AllActiveSessions(
        active_sessions=[
            ActiveSession(
                config_key=ConfigKey(session_id="session_id"),
                run_control_address="test-host:50123",
            )
        ]
    )
    context = MagicMock()
    context.get_driver.return_value = driver

    result = CliRunner().invoke(
        load_session, ["-f", "dummy_file", "-i", "session_id"], obj=context
    )

    assert result.exit_code == 0, result.output
    assert driver.method_calls == [
        call.load_session("dummy_file", "session_id"),
        call.list_all_sessions(),
    ]
    assert "Controller endpoint: 'test-host:50123' for session ID 'session_id'" in (
        context.print.call_args.args[0].renderable
    )


def test_load_session_command_does_not_boot_after_load_failure():
    driver = MagicMock()
    driver.load_session.side_effect = RuntimeError("Session could not be loaded")
    context = MagicMock()
    context.get_driver.return_value = driver

    result = CliRunner().invoke(
        load_session, ["-f", "dummy_file", "-i", "session_id"], obj=context
    )

    assert result.exit_code != 0
    driver.provision_rc.assert_not_called()
    driver.list_all_sessions.assert_not_called()
    context.print.assert_not_called()


def test_terminate_session_command():
    context = MagicMock()
    driver = context.get_driver.return_value

    result = CliRunner().invoke(terminate_session, ["session_id"], obj=context)

    assert result.exit_code == 0, result.output
    driver.terminate_session.assert_called_once_with("session_id")


def test_deprovision_rc_uses_lifetime_manager(
    session_manager, mock_context, monkeypatch
):
    session = ActiveSession(
        name="session_to_stop",
        user="dummy_user",
        config_key=ConfigKey(file="dummy_file", session_id="session_id"),
        run_control_address="localhost:50005",
    )
    session_manager._active_sessions["session_id"] = session
    session_manager._run_control_process_uuids["session_id"] = "run_control_uuid"
    other_session = ActiveSession(
        name="session_to_stop",
        user="dummy_user",
        config_key=ConfigKey(file="dummy_file", session_id="other_id"),
        run_control_address="localhost:50006",
    )
    session_manager._active_sessions["other_id"] = other_session
    session_manager._run_control_process_uuids["other_id"] = "other_uuid"
    lifetime_manager = MagicMock()
    lifetime_manager.is_process_alive.return_value = False
    monkeypatch.setattr(
        session_manager,
        "_get_run_control_lifetime_manager",
        lambda: lifetime_manager,
    )
    request = DeprovisionRCRequest(session_id="session_id")

    response = session_manager.deprovision_rc(request, mock_context)
    assert isinstance(response, DeprovisionRCResponse)

    lifetime_manager.kill_process.assert_called_once_with("run_control_uuid")
    lifetime_manager.is_process_alive.assert_called_once_with("run_control_uuid")
    assert not session.HasField("run_control_address")
    assert "session_id" not in session_manager._active_sessions
    assert "session_id" not in session_manager._run_control_process_uuids
    assert session_manager._active_sessions["other_id"] is other_session
    assert other_session.run_control_address == "localhost:50006"
    assert session_manager._run_control_process_uuids["other_id"] == "other_uuid"
    assert response.name == "session_to_stop"


@pytest.mark.parametrize("kill_raises", [False, True])
def test_deprovision_rc_preserves_session_on_stop_failure(
    session_manager, mock_context, monkeypatch, kill_raises
):
    session = ActiveSession(
        config_key=ConfigKey(session_id="session_id"),
        run_control_address="localhost:50005",
    )
    session_manager._active_sessions["session_id"] = session
    session_manager._run_control_process_uuids["session_id"] = "run_control_uuid"
    lifetime_manager = MagicMock()
    lifetime_manager.is_process_alive.return_value = True
    if kill_raises:
        lifetime_manager.kill_process.side_effect = RuntimeError("Stop failed")
    monkeypatch.setattr(
        session_manager,
        "_get_run_control_lifetime_manager",
        lambda: lifetime_manager,
    )

    with pytest.raises(RuntimeError if kill_raises else DruncSetupException):
        session_manager.deprovision_rc(
            DeprovisionRCRequest(session_id="session_id"), mock_context
        )

    assert session_manager._active_sessions["session_id"] is session
    assert session.run_control_address == "localhost:50005"
    assert (
        session_manager._run_control_process_uuids["session_id"] == "run_control_uuid"
    )


def test_deprovision_rc_rejects_missing_session(session_manager, mock_context):
    request = DeprovisionRCRequest(session_id="missing_session")

    with pytest.raises(DruncSetupException) as excinfo:
        session_manager.deprovision_rc(request, mock_context)
    assert "No active session with ID 'missing_session'" in excinfo.value.details


def test_shutdown_terminates_all_run_controls(session_manager):
    lifetime_manager = MagicMock()
    lifetime_manager.is_process_alive.return_value = False
    session_manager._run_control_lifetime_manager = lifetime_manager
    for session_id, process_uuid in (
        ("session_1", "run_control_1"),
        ("session_2", "run_control_2"),
    ):
        session_manager._active_sessions[session_id] = ActiveSession(
            name=session_id,
            user="dummy_user",
            config_key=ConfigKey(file="dummy_file", session_id=session_id),
            run_control_address="localhost:50005",
        )
        session_manager._run_control_process_uuids[session_id] = process_uuid

    session_manager.shutdown()

    lifetime_manager.kill_process.assert_any_call("run_control_1")
    lifetime_manager.kill_process.assert_any_call("run_control_2")
    lifetime_manager.shutdown.assert_called_once()
    assert not session_manager._run_control_process_uuids
    assert all(
        not session.HasField("run_control_address")
        for session in session_manager._active_sessions.values()
    )
