"""
This module tests that the SessionManagerDriver correctly invokes the underlying
gRPC stub methods and properly handles gRPC exceptions.

They use a real stub and interceptor and a mocked channel.
"""

from unittest.mock import call, patch

import grpc
import pytest
from druncschema.request_response_pb2 import ResponseFlag
from druncschema.session_manager_pb2 import (
    ConfigKey,
    DeprovisionRCRequest,
    DeprovisionRCResponse,
    LoadSessionRequest,
    LoadSessionResponse,
    ProvisionRCRequest,
)

from drunc.utils.grpc_utils import GrpcErrorDetails


def test_terminate_session_uses_deprovision_rc_rpc(mock_driver):
    with patch.object(mock_driver, "stub") as stub:
        stub.deprovision_rc.return_value = DeprovisionRCResponse(
            name="test-name", flag=ResponseFlag.EXECUTED_SUCCESSFULLY
        )
        response = mock_driver.terminate_session("session_id", timeout=12)

        stub.deprovision_rc.assert_called_once_with(
            DeprovisionRCRequest(token=mock_driver.token, session_id="session_id"),
            timeout=12,
        )
        assert response is stub.deprovision_rc.return_value
        mock_driver.log.info.assert_called_once_with(
            "Session 'test-name' (ID: 'session_id') terminated successfully"
        )


def test_terminate_session_does_not_log_success_on_failure(mock_driver):
    with patch.object(mock_driver, "stub") as stub:
        stub.deprovision_rc.return_value = DeprovisionRCResponse(
            name="test-name", flag=ResponseFlag.FAILED
        )

        response = mock_driver.terminate_session("session_id")

        assert response.flag == ResponseFlag.FAILED
        mock_driver.log.info.assert_not_called()


def test_load_session_boots_run_control(mock_driver):
    with patch.object(mock_driver, "stub") as stub:
        expected_response = LoadSessionResponse()
        stub.load_session.return_value = expected_response

        response = mock_driver.load_session("config.data.xml", "session_id", timeout=12)

        assert response is expected_response
        assert stub.method_calls == [
            call.load_session(
                LoadSessionRequest(
                    config_key=ConfigKey(
                        file="config.data.xml", session_id="session_id"
                    )
                ),
                timeout=12,
            ),
            call.provision_rc(
                ProvisionRCRequest(token=mock_driver.token, session_id="session_id"),
                timeout=12,
            ),
        ]


@pytest.mark.parametrize("failed_method", ["load_session", "provision_rc"])
def test_load_session_propagates_rpc_failure(mock_driver, failed_method):
    with patch.object(mock_driver, "stub") as stub:
        rpc_error = grpc.RpcError("Simulated gRPC failure")
        getattr(stub, failed_method).side_effect = rpc_error

        with pytest.raises(grpc.RpcError) as error:
            mock_driver.load_session("config.data.xml", "session_id")

        assert error.value is rpc_error
        stub.load_session.assert_called_once()
        if failed_method == "load_session":
            stub.provision_rc.assert_not_called()
        else:
            stub.provision_rc.assert_called_once()


@pytest.mark.parametrize(
    "method_name", ["describe", "list_all_sessions", "list_all_configs"]
)
def test_grpc_error_handling(mock_driver, method_name):
    """
    Test that gRPC errors are handled and logged.
    """

    grpc_error = grpc.RpcError("Simulated gRPC failure")
    mock_driver._fake_channel.error = grpc_error

    error_details = GrpcErrorDetails(
        code="INVALID_ARGUMENT",
        message="Invalid request parameters",
        details=["field_violations: field=token, description=Invalid token format"],
    )

    with (
        patch("drunc.utils.grpc_utils.extract_grpc_rich_error") as mock_extract,
        patch("drunc.utils.grpc_utils.handle_grpc_error") as mock_handler,
    ):
        mock_extract.return_value = error_details
        mock_handler.side_effect = grpc_error

        # Execute driver method
        with pytest.raises(grpc.RpcError):
            getattr(mock_driver, method_name)()

        # Assert the interceptor successfully caught the error
        mock_extract.assert_called_once_with(grpc_error)
        mock_handler.assert_called_once_with(grpc_error)

        logged = mock_driver.log.error.call_args_list[0][0][0]
        assert logged == error_details


@pytest.mark.parametrize(
    "method_name, expected_response",
    [
        ("describe", "describe_response"),
        ("list_all_sessions", "all_active_sessions_response"),
        ("list_all_configs", "all_config_keys_response"),
    ],
    indirect=["expected_response"],
)
def test_grpc_success(mock_driver, method_name, expected_response):
    mock_driver._fake_channel.response = expected_response

    response = getattr(mock_driver, method_name)()

    assert response == expected_response


@pytest.mark.parametrize(
    "method_name", ["describe", "list_all_sessions", "list_all_configs"]
)
def test_grpc_error_fallback(mock_driver, method_name):
    """
    Test that the client correctly handles a gRPC error when no rich error details are available.
    """
    grpc_error = grpc.RpcError("Basic gRPC error")
    mock_driver._fake_channel.error = grpc_error

    error_details = GrpcErrorDetails(
        code="UNKNOWN", message="Basic gRPC error", details=[]
    )

    with (
        patch("drunc.utils.grpc_utils.extract_grpc_rich_error") as mock_extract,
        patch("drunc.utils.grpc_utils.handle_grpc_error") as mock_handler,
    ):
        mock_extract.return_value = error_details
        mock_handler.side_effect = grpc_error

        # Execute driver method
        with pytest.raises(grpc.RpcError):
            getattr(mock_driver, method_name)()

        # Assert fallback logic
        mock_extract.assert_called_once()
        logged = mock_driver.log.error.call_args_list[0][0][0]
        assert logged == error_details
