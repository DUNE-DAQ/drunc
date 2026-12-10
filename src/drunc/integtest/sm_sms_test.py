import functools
import os
import re

import integrationtest.data_classes as idc
from daqconf.utils import find_free_port
from integ_test_utils import get_text_between_echo_markers, strip_ansi

print = functools.partial(print, flush=True)

pytest_plugins = "integrationtest.integrationtest_drunc"

daq_session_name = "sm-sms-test"

conf_dict = idc.integtest_params_for_predefined_dunedaq_config()
conf_dict.predefined_config_db = (
    os.environ.get("DAQSYSTEMTEST_SHARE")
    + "/config/daqsystemtest/example-configs.data.xml"
)
conf_dict.daq_session_name = daq_session_name

confgen_arguments = {"SmallFootprint": conf_dict}

session_manager_port = find_free_port(50020, 52000)

session_manager_commands = """
    echo test_local_echo
    echo --server test_server_echo
    
    echo pre_list_empty
    list_all_sessions
    echo post_list_empty
    
    echo pre_list_configs
    list_all_configs
    echo post_list_configs
    
    echo pre_load_session
    echo --server server_pre_load_session
    load_session -f example-configs.data.xml -i local-1x1-config
    echo --server server_post_load_session
    echo post_load_session
    
    echo pre_list_sessions_after_load
    list_all_sessions
    echo post_list_sessions_after_load

    echo pre_terminate_session
    terminate_session local-1x1-config
    echo post_terminate_session

    echo pre_list_sessions_after_terminate
    list_all_sessions
    echo post_list_sessions_after_terminate
""".split()

session_manager_app = idc.DAQControlApplication(
    "sm",
    ["drunc-session-manager", str(session_manager_port)],
    idc.KeyPhraseWaitParameters(
        search_phrase="listening on port",
        timeout_waiting_for_first_msg=5,
        wait_time_after_last_msg=5,
    ),
)

session_manager_shell_app = idc.DAQControlApplication(
    "sms",
    [
        "drunc-session-manager-shell",
        f"localhost:{session_manager_port}",
    ],
    idc.KeyPhraseWaitParameters(
        search_phrase="Starting session manager shell",
        timeout_waiting_for_first_msg=5,
        wait_time_after_last_msg=5,
    ),
)

session_manager_command_set = idc.DAQCommandSet(
    "sms",
    session_manager_commands,
    idc.KeyPhraseWaitParameters(
        search_phrase="post_list_sessions_after_terminate",
        timeout_waiting_for_first_msg=60,
        wait_time_after_last_msg=5,
    ),
)

daq_session_ingredients = {
    "MultiRCAppSession": idc.DAQSessionIngredients(
        [session_manager_app, session_manager_shell_app],
        [session_manager_command_set],
    )
}


def test_dunerc_success(run_dunerc) -> None:
    assert run_dunerc.completed_processes["sms"].returncode == 0


def test_echos(run_dunerc) -> None:
    shell_lines = strip_ansi(run_dunerc.completed_processes["sms"].stdout).splitlines()
    server_lines = strip_ansi(run_dunerc.completed_processes["sm"].stdout).splitlines()

    assert any("test_local_echo" in line for line in shell_lines), (
        "Did not find test local echo"
    )
    assert any("test_server_echo" in line for line in server_lines), (
        "Did not find test server echo"
    )


def test_list_empty_session(run_dunerc) -> None:
    shell_lines = strip_ansi(run_dunerc.completed_processes["sms"].stdout).splitlines()
    initial_sessions = get_text_between_echo_markers(
        shell_lines, "pre_list_empty", "post_list_empty"
    )
    assert 'name: "session_manager"' in initial_sessions
    assert "active_sessions {" not in initial_sessions


def test_list_configs(run_dunerc) -> None:
    shell_lines = strip_ansi(run_dunerc.completed_processes["sms"].stdout).splitlines()
    config_listing = get_text_between_echo_markers(
        shell_lines, "pre_list_configs", "post_list_configs"
    )
    expected_config_entries = (
        'file: "example-configs.data.xml"',
        'session_id: "local-1x1-config"',
        'file: "timing.data.xml"',
        'session_id: "test-session"',
    )
    missing_entries = [
        entry for entry in expected_config_entries if entry not in config_listing
    ]
    assert not missing_entries, (
        f"Missing config entries: {missing_entries}\n{config_listing}"
    )


def test_load_session(run_dunerc) -> None:
    shell_lines = strip_ansi(run_dunerc.completed_processes["sms"].stdout).splitlines()
    loaded_response = get_text_between_echo_markers(
        shell_lines, "pre_load_session", "post_load_session"
    )
    expected_session_fields = (
        'name: "session_name"',
        'user: "session_user"',
        'file: "example-configs.data.xml"',
        'session_id: "local-1x1-config"',
    )
    missing_fields = [
        field for field in expected_session_fields if field not in loaded_response
    ]
    assert not missing_fields, (
        f"Missing loaded-session fields: {missing_fields}\n{loaded_response}"
    )
    endpoint = re.search(
        r"Controller endpoint:\s*'([a-zA-Z0-9][a-zA-Z0-9.-]*):(\d+)'\s*"
        r"for session ID[\s\u2502]*'local-1x1-config'",
        loaded_response,
    )
    assert endpoint, f"Missing controller endpoint for session:\n{loaded_response}"
    assert 1 <= int(endpoint.group(2)) <= 65535

    server_lines = strip_ansi(run_dunerc.completed_processes["sm"].stdout).splitlines()
    server_load_log = get_text_between_echo_markers(
        server_lines, "server_pre_load_session", "server_post_load_session"
    )
    assert (
        "Loading session: 'local-1x1-config' from file: 'example-configs.data.xml'"
        in server_load_log
    )


def test_list_sessions_after_load(run_dunerc) -> None:
    shell_lines = strip_ansi(run_dunerc.completed_processes["sms"].stdout).splitlines()
    final_sessions = get_text_between_echo_markers(
        shell_lines,
        "pre_list_sessions_after_load",
        "post_list_sessions_after_load",
    )
    expected_active_session_fields = (
        "active_sessions {",
        'name: "session_name"',
        'user: "session_user"',
        'session_id: "local-1x1-config"',
    )
    missing_fields = [
        field for field in expected_active_session_fields if field not in final_sessions
    ]
    assert not missing_fields, (
        f"Missing active-session fields: {missing_fields}\n{final_sessions}"
    )


def test_terminate_session(run_dunerc) -> None:
    shell_lines = strip_ansi(run_dunerc.completed_processes["sms"].stdout).splitlines()
    termination = get_text_between_echo_markers(
        shell_lines, "pre_terminate_session", "post_terminate_session"
    )
    assert re.search(
        r"Session\s+'session_name'\s*\(ID:\s*'local-1x1-config'\)\s*"
        r"terminated\s+successfully",
        termination,
    ), f"Missing session termination confirmation:\n{termination}"


def test_list_sessions_after_terminate(run_dunerc) -> None:
    shell_lines = strip_ansi(run_dunerc.completed_processes["sms"].stdout).splitlines()
    final_sessions = get_text_between_echo_markers(
        shell_lines,
        "pre_list_sessions_after_terminate",
        "post_list_sessions_after_terminate",
    )
    assert "active_sessions {" not in final_sessions, final_sessions
