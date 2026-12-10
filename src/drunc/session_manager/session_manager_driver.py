"""Driver for the session manager service."""

import grpc
from druncschema.common_pb2 import LoggerTarget, SendLogRequest, SendLogResponse
from druncschema.description_pb2 import Description
from druncschema.request_response_pb2 import Request, ResponseFlag
from druncschema.session_manager_pb2 import (
    AllActiveSessions,
    AllConfigKeys,
    ConfigKey,
    DeprovisionRCRequest,
    DeprovisionRCResponse,
    LoadSessionRequest,
    LoadSessionResponse,
    ProvisionRCRequest,
)
from druncschema.session_manager_pb2_grpc import SessionManagerStub
from druncschema.token_pb2 import Token

from drunc.utils.grpc_utils import (
    RichErrorClientInterceptor,
    copy_token,
)
from drunc.utils.utils import get_logger


class SessionManagerDriver:
    """Provides an interface to the session manager service.

    This class provides the client-side methods required to interact with a remote
    session manager service, via gRPC connections.
    """

    def __init__(self, address: str, token: Token):
        """Create a new session manager driver instance.

        Args:
            address: The address of the session manager service.
            token: The token for authentication.
            **kwargs: Additional keyword arguments for the driver.
        """
        self.log = get_logger("session_manager.iface.SessionManagerDriver")
        self.address = address
        options = [
            ("grpc.keepalive_time_ms", 60000)  # pings the server every 60 seconds
        ]
        raw_channel = grpc.insecure_channel(self.address, options=options)
        rich_interceptor = RichErrorClientInterceptor(logger=self.log)
        self.channel = grpc.intercept_channel(raw_channel, rich_interceptor)
        self.stub = SessionManagerStub(self.channel)
        self.token = copy_token(token)
        self.log = get_logger("session_manager_driver", rich_handler=True)

    def describe(self, timeout: int | float = 60) -> Description:
        """Describe the session manager service.

        Args:
            timeout: The timeout for the gRPC call in seconds.

        Returns:
            A response containing the description of the service.
        """
        self.log.info(f"Sending describe request to session manager at {self.address}")

        request = Request(token=copy_token(self.token))

        response: Description = self.stub.describe(request, timeout=timeout)

        return response

    def list_all_sessions(self, timeout: int | float = 60) -> AllActiveSessions:
        """List all active sessions managed by the session manager.

        Args:
            timeout: The timeout for the gRPC call in seconds.

        Returns:
            A response containing a list of all active sessions.
        """
        self.log.info(
            f"Sending list_all_sessions request to session manager at {self.address}"
        )

        request = Request(token=copy_token(self.token))

        response: AllActiveSessions = self.stub.list_all_sessions(
            request, timeout=timeout
        )

        return response

    def list_all_configs(self, timeout: int | float = 60) -> AllConfigKeys:
        """List all available configurations in the session manager.

        Args:
            timeout: The timeout for the gRPC call in seconds.

        Returns:
            A response containing all available configuration keys.
        """
        self.log.info(
            f"Sending list_all_configs request to session manager at {self.address}"
        )

        request = Request(token=copy_token(self.token))

        response: AllConfigKeys = self.stub.list_all_configs(request, timeout=timeout)

        return response

    def load_session(
        self, file: str, session_id: str, timeout: int | float = 60
    ) -> LoadSessionResponse:
        """Load a session and boot its run control.

        Args:
            file: The file containing the session to load.
            session_id: The ID of the session to load.
            timeout: The timeout for each gRPC call in seconds.

        Returns:
            LoadSessionResponse: A response containing loaded session metadata.
        """
        self.log.info(
            f"Sending load_session request to session manager at {self.address}"
        )

        request = LoadSessionRequest(
            config_key=ConfigKey(
                file=file,
                session_id=session_id,
            )
        )

        response: LoadSessionResponse = self.stub.load_session(request, timeout=timeout)

        # Keep the boot command separate in the server, but have only a single call in the driver
        # This is by design, since the load session should do everything
        # but we still want to separate the RPC commands (afaik)
        provision_request = ProvisionRCRequest(
            token=copy_token(self.token), session_id=session_id
        )
        self.stub.provision_rc(provision_request, timeout=timeout)

        return response

    def send_log(
        self,
        text: str,
        severity: str = "INFO",
        logger: LoggerTarget.ValueType = LoggerTarget.MAIN,
        timeout: int | float = 60,
    ) -> SendLogResponse:
        """Send a log message to the process manager over gRPC.

        Args:
            text: The message to log.
            severity: The log severity, such as ``INFO`` or ``ERROR``.
            logger: The server logger target.
            timeout: The gRPC request timeout in seconds.

        Returns:
            The response from the process manager.

        Raises:
            grpc.RpcError: If the gRPC request fails.
        """
        request = SendLogRequest(
            token=copy_token(self.token),
            text=text,
            severity=severity,
            logger=logger,
        )
        self.stub.send_log(request, timeout=timeout)

    def terminate_session(
        self, session_id: str, timeout: int | float = 60
    ) -> DeprovisionRCResponse:
        """Stop the run control and remove its active session."""
        request = DeprovisionRCRequest(
            token=copy_token(self.token), session_id=session_id
        )

        response: DeprovisionRCResponse = self.stub.deprovision_rc(
            request, timeout=timeout
        )
        if response.flag == ResponseFlag.EXECUTED_SUCCESSFULLY:
            self.log.info(
                f"Session '{response.name}' (ID: '{session_id}') terminated successfully"
            )
        return response
