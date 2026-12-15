import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Callable, List, TypeVar

import grpc
from daqpytools.logging import LogHandlerConf, setup_daq_ers_logger
from druncschema.authoriser_pb2 import ActionType, SystemType
from druncschema.common_pb2 import LoggerTarget, SendLogRequest, SendLogResponse
from druncschema.controller_pb2 import (
    DescribeFSMRequest,
    DescribeFSMResponse,
    DescribeRequest,
    DescribeResponse,
    ExcludeRequest,
    ExcludeResponse,
    ExecuteExpertCommandRequest,
    ExecuteExpertCommandResponse,
    ExecuteFSMCommandRequest,
    ExecuteFSMCommandResponse,
    FSMCommand,
    FSMResponseFlag,
    IncludeRequest,
    IncludeResponse,
    RecomputeStatusRequest,
    RecomputeStatusResponse,
    Status,
    StatusRequest,
    StatusResponse,
    SurrenderControlRequest,
    SurrenderControlResponse,
    TakeControlRequest,
    TakeControlResponse,
    ToErrorRequest,
    ToErrorResponse,
    WhoIsInChargeRequest,
    WhoIsInChargeResponse,
)
from druncschema.controller_pb2_grpc import ControllerServicer
from druncschema.description_pb2 import Description
from druncschema.generic_pb2 import ResponseError
from druncschema.opmon.FSM_pb2 import FSMStatus
from druncschema.opmon.generic_pb2 import RunInfo
from druncschema.request_response_pb2 import ResponseFlag
from druncschema.token_pb2 import Token
from google.protobuf.message import Message
from google.rpc import code_pb2, error_details_pb2
from grpc import ServicerContext

from drunc.authoriser.configuration import DummyAuthoriserConfHandler
from drunc.authoriser.decorators import authentified_and_authorised
from drunc.authoriser.dummy_authoriser import DummyAuthoriser
from drunc.connectivity_service.client import ConnectivityServiceClient
from drunc.connectivity_service.exceptions import ApplicationLookupUnsuccessful
from drunc.controller.children_interface.child_node import ChildNode
from drunc.controller.children_interface.rest_api_child import ResponseListener
from drunc.controller.controller_actor import ControllerActor
from drunc.controller.decorators import in_control, publish_command_time
from drunc.controller.stateful_node import CannotExclude, CannotInclude, StatefulNode
from drunc.controller.utils import (
    ControllerMonitoringMetrics,
    get_detector_name,
    get_status_message,
)
from drunc.exceptions import (
    ChildCommandException,
    DruncException,
)
from drunc.fsm.actions.utils import get_dotdrunc_json
from drunc.fsm.configuration import FSMConfHandler
from drunc.fsm.exceptions import (
    DotDruncJsonIncorrectFormat,
    DotDruncJsonNotFound,
)
from drunc.fsm.utils import convert_fsm_transition
from drunc.utils.grpc_utils import (
    ServerTimeout,
    ServerUnreachable,
    extract_grpc_rich_error,
    pack_to_any,
)
from drunc.utils.utils import get_logger

T = TypeVar("T")


class Controller(ControllerServicer):
    children_nodes: List[ChildNode] = []

    def __init__(self, configuration, name: str, session: str, token: Token):
        """C'tor. Note that controllers require the ERS variables defined
        in OKS to exist as env variables!"""
        super().__init__()

        self._previous_error_state = False
        self.name = name
        self.session = session
        self.monitoring_metrics = ControllerMonitoringMetrics()
        self.handlerconf = LogHandlerConf(init_ers=True)
        self.log = get_logger(f"controller.core.{name}_ctrl")
        setup_daq_ers_logger(self.log, session, f"drunc.{name}_ctrl")
        log_init = get_logger("controller.core.__init__")
        log_init.info(f"Initialising controller '{name}' with session '{session}'")

        self.configuration = configuration
        self.top_segment_controller = (
            self.configuration.db.get_dal(
                class_name="Session", uid=self.configuration.oks_key.session
            ).segment.controller.id
            == self.name
        )
        self.custom_origin = {"top_segment_controller": self.top_segment_controller}

        self.runinfo = {}
        self.runinfo["Configuration"] = self.configuration.initial_data.removeprefix(
            "oksconflibs:"
        )
        self.opmon_publisher = getattr(self.configuration, "opmon_publisher", None)
        self.stop_event: threading.Event | None = None
        self.thread: threading.Thread | None = None

        self.fsm_config = FSMConfHandler.from_pyobject(
            data=self.configuration.controller.fsm,
        )

        self.stateful_node = StatefulNode(
            fsm_configuration=self.fsm_config,
            publisher=self.controller_publisher,
            init_state="initialising",
            name=name,
            session=session,
            top_segment_controller=self.top_segment_controller,
        )

        dach = DummyAuthoriserConfHandler.from_pyobject(
            data=self.configuration.authoriser,
        )
        self.authoriser = DummyAuthoriser(dach, SystemType.CONTROLLER)

        self.actor = ControllerActor(token)

        self.connectivity_service = None
        self.connectivity_service_thread = None
        self.uri = ""
        if self.configuration.session.connectivity_service:
            # Remaps the localhost into the correct server
            # and also grabs the correct port from the right environment from the config

            connection_server_host = (
                self.configuration.session.connectivity_service.host
            )
            connection_port = os.getenv("CONNECTION_PORT")
            if connection_server_host == "localhost":
                injected_hostname = os.getenv("DRUNC_HOST_NAME")
                if not injected_hostname:
                    raise ValueError("DRUNC_HOST_NAME environment variable is not set.")
                self.log.debug(
                    f"Remapping connectivity service host from 'localhost' to '{injected_hostname}'"
                )
                connection_server_host = injected_hostname

            log_init.info(
                f"Connectivity server {connection_server_host}:{connection_port} is enabled"
            )

            self.connectivity_service = ConnectivityServiceClient(
                session=self.session,
                address=f"{connection_server_host}:{connection_port}",
            )

    def init_controller(self) -> None:
        log_init_controller = get_logger("controller.core.init_controller")
        log_init_controller.info("Finishing initialisation of controller")

        try:
            log_init_controller.info("Initializing the controller children")
            self.children_nodes = self.configuration.init_children(
                session_name=self.session,
                init_token=self.actor.get_token(),
                connectivity_service=self.connectivity_service,
            )
        except ApplicationLookupUnsuccessful:
            log_init_controller.error(
                "Failed to find all child applications on the connectivity service. Check that all children are up and registered to the connectivity service."
            )
            self.stateful_node.to_error()
            return

        # At this point, we already waited for 60s for the children applications to
        # start and show up on the connectivity service
        # We now wait for each application to get from "initialising" to "ready"
        # Unfortunately, if an application crashed on boot and never made it to the
        # connectivity service,
        # its parent controller will only notice it after 60s, so we need to wait for a
        # _bit more_ than 60s for that controller to come out of initialising state.
        # Let's assume that parent controller takes 10s to get from initialising to
        # ready, in error state.
        timeout = 60 + 10

        time_start = time.time()

        while (
            time.time() - time_start < timeout
            and self.stateful_node.node_is_in_error() == False
        ):
            child_list = self.address_all()
            connected_indices, disconnected_indices = (
                self._partition_connected_children(
                    child_list,
                    operation_name="init_controller.status",
                )
            )
            child_responses = self.propagate_concurrently(
                lambda child, target: child.status(target),
                child_list,
                indices=connected_indices,
            )
            child_responses.extend(
                [
                    StatusResponse(
                        token=None,
                        name=child_list[i][0].name,
                        status=Status(
                            state="disconnected",
                            sub_state="disconnected",
                            in_error=child_list[i][0].state.in_error(),
                            included=child_list[i][0].included,
                        ),
                        flag=ResponseFlag.NOT_EXECUTED_NOT_READY,
                    )
                    for i in disconnected_indices
                ]
            )

            children_states = {}
            for response in child_responses:
                children_states[response.name] = response.status.state
                if response.status.in_error:
                    self.log.error(
                        f"Child {response.name} is in error state. Placing controller in error state."
                    )
                    self.stateful_node.to_error()

            if any([c.lower() != "initial" for c in children_states.values()]):
                time.sleep(0.5)
            else:
                break

        bad_children = [k for k, v in children_states.items() if v.lower() != "initial"]
        if bad_children:
            log_init_controller.error(
                f"Children that did not initialise in time: [red]{', '.join(bad_children).rstrip(', ')}[/]. Placing "
                "controller in error state."
            )
            self.stateful_node.to_error()

        for child in self.children_nodes:
            if child.name in bad_children:
                continue
            log_init_controller.info(f"Taking control of {child.name}")
            child.take_control(execute_on_all_subsequent_children_in_path=True)

        interval_s = getattr(self.configuration, "interval_s", 10.0)

        if self.opmon_publisher is not None:
            self.stop_event = threading.Event()
            self.thread = threading.Thread(
                target=self.threading_publish_state,
                args=(interval_s,),
                daemon=True,
            )
            self.thread.start()

        self.stateful_node.set_ready_state(True)
        log_init_controller.info("Controller ready")

    def controller_publisher(self, message, custom_origin: dict | None = None):
        if isinstance(message, FSMStatus) and message.in_error:
            if message.in_error and not self._previous_error_state:
                self.log.error(
                    f"{self.name} is now in an error state", extra=self.handlerconf.ERS
                )
            elif not message.in_error and self._previous_error_state:
                self.log.info(
                    f"{self.name} is now in a good state", extra=self.handlerconf.ERS
                )
            self._previous_error_state = message.in_error
        if self.opmon_publisher is not None:
            try:
                if custom_origin is None:
                    custom_origin = {}

                self.opmon_publisher.publish(
                    message=message,
                    custom_origin=custom_origin | self.custom_origin,
                )
                self.log.debug(f"Published {type(message)} to OpMon")
            except Exception as e:
                self.log.error(f"Failed to publish to OpMon: {e}")

    def threading_publish_state(self, interval_s: float = 10.0):
        while not self.stop_event.is_set():
            try:
                self.stateful_node.publish_state()
                current_state = self.stateful_node.get_node_operational_state()
                self.log.debug(
                    f"Publishing periodic FSM status: {current_state} every {interval_s}s"
                )

                if self.runinfo and self.runinfo.get("run", None) is not None:
                    self.monitoring_metrics.run_type = self.runinfo.get(
                        "production_vs_test", ""
                    )
                    self.monitoring_metrics.run_number = self.runinfo.get("run", 0)
                    self.monitoring_metrics.disable_data_storage = self.runinfo.get(
                        "disable_data_storage", False
                    )
                    self.monitoring_metrics.trigger_rate = self.runinfo.get(
                        "trigger_rate", 0.0
                    )
                    self.monitoring_metrics.run_time_at_start = self.runinfo.get(
                        "run_time_at_start", 0
                    )

                if current_state not in ("none", "initial", "configured"):
                    if self.monitoring_metrics.run_time_at_start:
                        self.monitoring_metrics.run_time_since_start = int(
                            time.time() - self.monitoring_metrics.run_time_at_start
                        )

                self.log.debug(f"Publishing periodic run info every {interval_s}s")
                self.controller_publisher(
                    message=RunInfo(
                        run_type=self.monitoring_metrics.run_type,
                        trigger_rate=self.monitoring_metrics.trigger_rate,
                        run_number=self.monitoring_metrics.run_number,
                        disable_data_storage=self.monitoring_metrics.disable_data_storage,
                        run_time_at_start=int(
                            self.monitoring_metrics.run_time_at_start
                        ),
                        run_time_since_start=self.monitoring_metrics.run_time_since_start,
                        run_config_file=self.configuration.oks_path,
                        run_config_name=self.configuration.oks_key.session,
                    ),
                    # custom_origin = self.controller.custom_origin
                )
            except Exception as e:
                self.log.exception(f"Error while publishing periodic status: {e}")

            if self.stop_event.wait(timeout=interval_s):
                break

    def advertise_control_address(self, address):
        self.uri = address

        if not self.connectivity_service:
            return

        self.log.debug(
            f"Looking for connectivity service at address {self.connectivity_service.address}"
        )
        if not self.connectivity_service.is_ready(timeout=20):
            raise ValueError(
                "Connectivity service unavailable for control address advertising."
            )
        self.log.info(
            f"Registering {self.name} ({address}) to the connectivity service at {self.connectivity_service.address}"
        )

        self.running = True

        def update_connectivity_service(ctrler, connectivity_service, interval):
            while ctrler.running:
                ctrler.connectivity_service.publish(
                    ctrler.name + "_control",
                    ctrler.uri,
                    "RunControlMessage",
                )
                time.sleep(interval)

        self.connectivity_service_thread = threading.Thread(
            target=update_connectivity_service,
            args=(self, self.connectivity_service, 2),
            name="connectivity_service_updating_thread",
        )

        # lets roll
        self.connectivity_service_thread.start()

    def terminate(self):
        self.log.info(f"Terminating controller {self.name}")
        self.running = False

        if hasattr(self, "connectivity_service") and self.connectivity_service:
            if self.connectivity_service_thread:
                self.connectivity_service_thread.join()
            self.log.info("Unregistering from the connectivity service")
            self.connectivity_service.retract(self.name + "_control", fail_quickly=True)

        self.log.info("Stopping children")
        for child in self.children_nodes:
            self.log.debug(f"Stopping {child.name}")
            child.terminate()
        self.children_nodes = []

        if ResponseListener.exists():
            ResponseListener.get().terminate()

        if self.opmon_publisher and self.stop_event:
            self.log.debug("Stopping opmon publisher")
            try:
                self.stop_event.set()
                if self.thread:
                    self.thread.join(timeout=1.0)
                    if self.thread.is_alive():
                        self.log.debug(
                            "OpMon publisher thread did not stop within timeout, continuing shutdown"
                        )
                    else:
                        self.log.debug("opmon publisher stopped")
            except Exception as e:
                self.log.warning(f"Error stopping opmon publisher: {e}")

    def __del__(self):
        self.terminate()

    def parse_target_string(self, target: str) -> str:
        """Parse and check a target string.

        1. Set it to the current node name if it is empty.
        2. Ensure that it starts with the current node name.

        Args:
            target: The path to the target, as a raw string.

        Returns:
            The (possibly modified) target string.

        Raises:
            ValueError: If it does not start at the current node.
        """
        if not target:
            return self.name

        target_path = target.split("/")
        if target_path[0] != self.name:
            error_str = f"Target '{target}' does not start with '{self.name}'"
            self.log.error(error_str)
            raise ValueError(error_str)

        return target

    def address_target_path(
        self,
        target: str,
        execute_on_children: bool,
        include_excluded_nodes: bool = False,
    ) -> list[tuple[ChildNode, str]]:
        """Finds the next node(s) along a given path to a target node.

        Given a path from the current node to the target node, a list of node
        and target pairs is returned. This will contain either a single child
        node, next along the path, or all child nodes if the path is exhausted
        and the execute_on_children flag is set.

        Args:
            target: The path to the target from the current node.
            execute_on_children: If True, run on nodes beyond the target.
            include_excluded_nodes: If True, traverse ALL nodes, including
                those marked as excluded (default: False).

        Returns:
            A list of (child, target) for each addressed child.
        """
        next_target_path = target.split("/")[1:]

        # Still more path to go, so find the next node along it.
        if next_target_path:
            targets = [
                (child, "/".join(next_target_path))
                for child in self.children_nodes
                if child.name == next_target_path[0]
                and (child.included or include_excluded_nodes)
            ]
            if not targets:
                self.log.info(
                    f"'{next_target_path[0]}' is not a child of '{self.name}'"
                )
            if len(targets) > 1:
                self.log.warning(
                    f"Multiple children matched '{next_target_path[0]}' in '{self.name}'"
                )
            return targets

        # Handle execute_on_children only if the path is exhausted.
        if execute_on_children:
            return self.address_all(include_excluded_nodes=include_excluded_nodes)

        # Path is exhausted and we are NOT executing on children.
        return []

    def address_all(
        self,
        include_excluded_nodes: bool = False,
    ) -> list[tuple[ChildNode, str]]:
        """Finds all child nodes.

        Returns a list of node and target pairs for each child node. The
        returned data is structured the same as that of address_target_path.

        Args:
            include_excluded_nodes: If True, traverse ALL nodes, including
                those marked as excluded (default: False).

        Returns:
            A list of (child, target) for each addressed child.
        """
        return [
            (child, child.name)
            for child in self.children_nodes
            if child.included or include_excluded_nodes
        ]

    def _populate_response_error(
        self, response, error: Exception, command_name: str, *, log_extra=None
    ) -> None:
        """Populate common error fields without changing children or command state."""
        if isinstance(error, DruncException):
            self.log.error(f"Command '{command_name}' failed: {error}", extra=log_extra)
            response.flag = ResponseFlag.DRUNC_EXCEPTION_THROWN
            error_message = str(error)
            error_details = error.rich_details
        else:
            self.log.exception(
                f"Unexpected failure executing command '{command_name}'",
                extra=log_extra,
            )
            response.flag = ResponseFlag.UNHANDLED_EXCEPTION_THROWN
            error_message = (
                f"Unexpected failure executing command '{command_name}' on "
                f"'{self.name}'; check controller logs"
            )
            error_details = [
                error_details_pb2.ErrorInfo(
                    reason="UNEXPECTED_SERVER_ERROR",
                    domain="drunc",
                    metadata={"message": error_message},
                )
            ]
        # populate the protobuf
        response.error.CopyFrom(
            ResponseError(
                message=error_message,
                details=[pack_to_any(detail) for detail in error_details],
            )
        )

    @staticmethod
    def propagate_concurrently(
        child_callable: Callable[[ChildNode, str], T],
        child_list: list[tuple[ChildNode, str]],
        indices: list[int] | None = None,
        failure_response: Callable[[ChildNode], T] | None = None,
    ) -> list[T]:
        """Propagate commands concurrently to a list of children.
            maintaining the ordering of the children in the response list.

        Args:
            child_callable: Callable to be executed for each child, with
                arguments (child, target).
            child_list: List of (node, target) for each addressed child.
            indices: Optional list of indices selecting which entries from
                ``child_list`` to execute.
            failure_response: Create a failure response for each child when an error occurs.
                Successful responses are unchanged.
                Timeouts and unexpected exceptions become error responses when
                a factory is supplied.

        Returns:
            List of responses from each child.
        """

        def safe_call(child: ChildNode, target: str) -> T:
            """Wrapper for each child operation which handles exceptions and failure responses.

            It handles three outcomes:
            - success
            - expected failure (grpc.RpcError or DruncException) = Return a response containing
                wrapped errror details (ChildCommandException)
            - unexpected failures = Log the traceback and attach error details to response
            """
            try:
                return child_callable(child, target)  # preserve the child's response
            except Exception as error:
                # Unexpected failures
                if not isinstance(error, (grpc.RpcError, DruncException)):
                    if failure_response is None:
                        raise

                    log = get_logger("controller.core.propagate_concurrently")
                    log.exception(
                        "Unexpected failure contacting child '%s': %s",
                        child.name,
                        error,
                    )
                    message = (
                        f"Unexpected failure contacting child '{child.name}'. "
                        "Check controller logs"
                    )
                    error_info = error_details_pb2.ErrorInfo(
                        reason="UNEXPECTED_SERVER_ERROR",
                        domain="drunc",
                        metadata={"child_name": child.name, "message": message},
                    )

                    response = failure_response(child)
                    response.flag = ResponseFlag.UNHANDLED_EXCEPTION_THROWN
                    response.error.CopyFrom(
                        ResponseError(
                            message=message, details=[pack_to_any(error_info)]
                        )
                    )
                    return response

                # reraise ServerTimeout only if no failure response is provided
                # if raised by default, then if one child is in timeout we lose sibling's responses
                if isinstance(error, ServerTimeout) and failure_response is None:
                    raise  # should this propagate the server timeout as is or return a normal response?
                rpc_error: BaseException | None = error

                # Expected failures
                if isinstance(error, ServerUnreachable):
                    # ServerUnreachable may wrap the original gRPC error
                    while rpc_error is not None and not isinstance(
                        rpc_error, grpc.RpcError
                    ):
                        rpc_error = (
                            rpc_error.__cause__
                        )  # extract its status and structured details

                if isinstance(rpc_error, grpc.RpcError):
                    rich = extract_grpc_rich_error(rpc_error)
                    child_details = [
                        detail for detail in rich.details if isinstance(detail, Message)
                    ]
                    child_code = rich.code
                    child_message = rich.message
                elif isinstance(error, DruncException):
                    # if no underlying gRPC error use DruncException's own structured details.
                    child_details = error.rich_details
                    child_code = code_pb2.Code.Name(error.grpc_error_code)
                    child_message = str(error)

                child_error = ChildCommandException(
                    child_name=child.name,
                    child_details=child_details,
                    child_code=child_code,
                    child_message=child_message,
                )

                # if no fallback response factory is provided, raise the original child error
                if failure_response is None:
                    raise child_error from error

                response = failure_response(child)

                # Separate unexpected server errors from handled DRUNC exceptions.
                unexpected_failure = any(
                    isinstance(detail, error_details_pb2.ErrorInfo)
                    and detail.domain == "drunc"
                    and detail.reason == "UNEXPECTED_SERVER_ERROR"
                    for detail in child_error.specialised_details
                )
                response.flag = (
                    ResponseFlag.UNHANDLED_EXCEPTION_THROWN
                    if unexpected_failure
                    else ResponseFlag.DRUNC_EXCEPTION_THROWN
                )
                response.error.CopyFrom(
                    ResponseError(
                        message=str(child_error),
                        details=[
                            pack_to_any(detail) for detail in child_error.rich_details
                        ],
                    )
                )
                get_logger("controller.core.propagate_concurrently").error(
                    str(child_error)
                )
                return response

        selected_child_list = (
            child_list if indices is None else [child_list[i] for i in indices]
        )

        with ThreadPoolExecutor() as executor:
            return list(
                executor.map(
                    lambda child_target: safe_call(child_target[0], child_target[1]),
                    selected_child_list,
                )
            )

    @staticmethod
    def check_connections(
        child_list: list[tuple[ChildNode, str]],
    ) -> list[bool]:
        """Check connectivity for each child in the provided list.

        Args:
            child_list: List of (child, target) tuples to probe.

        Returns:
            A boolean list aligned with ``child_list`` where True means the
            corresponding child is reachable.
        """
        return Controller.propagate_concurrently(
            lambda child, _target: child.check_connection(),
            child_list,
        )

    def _partition_connected_children(
        self,
        child_list: list[tuple[ChildNode, str]],
        operation_name: str,
    ) -> tuple[list[int], list[int]]:
        """Split addressed children into reachable and unreachable groups.

        Args:
            child_list: List of (child, target) tuples to partition.
            operation_name: Name of the operation used in warning messages.

        Returns:
            A tuple ``(connected_indices, disconnected_indices)`` preserving
            the original ordering of ``child_list`` in each partition.
        """
        if not child_list:
            return [], []

        connections = self.check_connections(child_list)
        connected_indices: list[int] = []
        disconnected_indices: list[int] = []

        for i, is_connected in enumerate(connections):
            if is_connected:
                connected_indices.append(i)
            else:
                disconnected_indices.append(i)

        if disconnected_indices:
            disconnected_names = [child_list[i][0].name for i in disconnected_indices]
            warning = (
                f"Disconnected child node(s) while handling '{operation_name}': "
                f"{', '.join(disconnected_names)}"
            )
            self.log.warning(warning)

        return connected_indices, disconnected_indices

    ########################################################
    ############# Status, description commands #############
    ########################################################

    @authentified_and_authorised(action=ActionType.READ, system=SystemType.CONTROLLER)
    @publish_command_time
    def status(
        self, request: StatusRequest, context: ServicerContext
    ) -> StatusResponse:
        response = StatusResponse(
            token=None,
            name=self.name,
            flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
        )

        try:
            # Parse and validate target.
            try:
                request.target = self.parse_target_string(request.target)
            except ValueError:
                response.flag = ResponseFlag.NOT_EXECUTED_BAD_REQUEST_FORMAT
                return response

            # This node.
            if request.target == self.name or request.execute_along_path:
                status = get_status_message(self)
                response.status.CopyFrom(status)

            # Children nodes (ignore exclusion).
            child_list = self.address_target_path(
                request.target,
                request.execute_on_all_subsequent_children_in_path,
                include_excluded_nodes=True,
            )
            connected_indices, disconnected_indices = (
                self._partition_connected_children(
                    child_list,
                    operation_name="status",
                )
            )
            child_responses = self.propagate_concurrently(
                lambda child, target: child.status(
                    target,
                    request.execute_along_path,
                    request.execute_on_all_subsequent_children_in_path,
                ),
                child_list,
                indices=connected_indices,
                failure_response=lambda child: StatusResponse(
                    name=child.name,
                    status=Status(
                        state="error",
                        sub_state="error",
                        in_error=True,
                        included=child.included,
                    ),
                ),
            )
            child_responses.extend(
                [
                    StatusResponse(
                        token=None,
                        name=child_list[i][0].name,
                        status=Status(
                            state="disconnected",
                            sub_state="disconnected",
                            in_error=child_list[i][0].state.in_error(),
                            included=child_list[i][0].included,
                        ),
                        flag=ResponseFlag.NOT_EXECUTED_NOT_READY,
                    )
                    for i in disconnected_indices
                ]
            )
            response.children.extend(child_responses)
            return response
        except Exception as error:
            self._populate_response_error(response, error, "status")
            return response

    @authentified_and_authorised(action=ActionType.READ, system=SystemType.CONTROLLER)
    @publish_command_time
    def describe(
        self, request: DescribeRequest, context: ServicerContext
    ) -> DescribeResponse:
        response = DescribeResponse(
            token=None,
            name=self.name,
            flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
        )

        try:
            # Parse and validate target.
            request.target = self.parse_target_string(request.target)
        except ValueError:
            response.flag = ResponseFlag.NOT_EXECUTED_BAD_REQUEST_FORMAT
            return response

        # This node.
        if request.target == self.name or request.execute_along_path:
            description = Description(
                type="controller",
                name=self.name,
                endpoint=self.uri if self.uri is not None else "unknown",
                info=get_detector_name(self.configuration),
                session=self.session,
                commands=None,
            )
            response.description.CopyFrom(description)

        # Children nodes (ignore exclusion).
        child_list = self.address_target_path(
            request.target,
            request.execute_on_all_subsequent_children_in_path,
            include_excluded_nodes=True,
        )
        connected_indices, disconnected_indices = self._partition_connected_children(
            child_list,
            operation_name="describe",
        )
        child_responses = self.propagate_concurrently(
            lambda child, target: child.describe(
                target,
                request.execute_along_path,
                request.execute_on_all_subsequent_children_in_path,
            ),
            child_list,
            indices=connected_indices,
            failure_response=lambda child: DescribeResponse(name=child.name),
        )

        child_responses.extend(
            [
                DescribeResponse(
                    token=None,
                    name=child_list[i][0].name,
                    flag=ResponseFlag.NOT_EXECUTED_NOT_READY,
                )
                for i in disconnected_indices
            ]
        )
        response.children.extend(child_responses)

        return response

    @authentified_and_authorised(action=ActionType.READ, system=SystemType.CONTROLLER)
    @publish_command_time
    def describe_fsm(
        self, request: DescribeFSMRequest, context: ServicerContext
    ) -> DescribeFSMResponse:
        response = DescribeFSMResponse(
            token=None,
            name=self.name,
            flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
        )

        try:
            # Parse and validate target.
            request.target = self.parse_target_string(request.target)
        except ValueError:
            response.flag = ResponseFlag.NOT_EXECUTED_BAD_REQUEST_FORMAT
            return response

        # This node.
        if request.target == self.name or request.execute_along_path:
            if request.key == "all-transitions":
                description = convert_fsm_transition(
                    self.stateful_node.get_all_fsm_transitions()
                )
            elif request.key == "":
                description = convert_fsm_transition(
                    self.stateful_node.get_fsm_transitions()
                )
            else:
                all_transitions = self.stateful_node.get_all_fsm_transitions()
                interesting_transitions = []
                for transition in all_transitions:
                    if request.key == transition.source:
                        interesting_transitions += [transition]
                    if request.key == transition.name:
                        interesting_transitions += [transition]
                description = convert_fsm_transition(interesting_transitions)

            description.type = "controller"
            description.name = self.name
            description.session = self.session
            description.sequences.extend(self.stateful_node.get_fsm_sequences())
            response.description.CopyFrom(description)

        # Children nodes (ignore exclusion).
        child_list = self.address_target_path(
            request.target,
            request.execute_on_all_subsequent_children_in_path,
            include_excluded_nodes=True,
        )
        connected_indices, disconnected_indices = self._partition_connected_children(
            child_list,
            operation_name="describe_fsm",
        )
        child_responses = self.propagate_concurrently(
            lambda child, target: child.describe_fsm(
                target,
                request.execute_along_path,
                request.execute_on_all_subsequent_children_in_path,
                request.key,
            ),
            child_list,
            indices=connected_indices,
            failure_response=lambda child: DescribeFSMResponse(name=child.name),
        )
        child_responses.extend(
            [
                DescribeFSMResponse(
                    token=None,
                    name=child_list[i][0].name,
                    flag=ResponseFlag.NOT_EXECUTED_NOT_READY,
                )
                for i in disconnected_indices
            ]
        )
        response.children.extend(child_responses)

        return response

    ########################################
    ############# FSM commands #############
    ########################################

    @authentified_and_authorised(action=ActionType.UPDATE, system=SystemType.CONTROLLER)
    @in_control
    @publish_command_time
    def execute_fsm_command(
        self,
        request: ExecuteFSMCommandRequest,
        context: ServicerContext,
    ) -> ExecuteFSMCommandResponse:
        response = ExecuteFSMCommandResponse(
            token=None,
            name=self.name,
            command_name=request.command.command_name,
            fsm_flag=FSMResponseFlag.FSM_EXECUTED_SUCCESSFULLY,
            flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
        )
        command_name = response.command_name
        try:
            # Parse and validate target.
            try:
                request.target = self.parse_target_string(request.target)
            except ValueError:
                response.flag = ResponseFlag.NOT_EXECUTED_BAD_REQUEST_FORMAT
                return response

            # Extract command information.
            command = request.command

            fsm_cmd_log = (
                f"FSM command run: {command_name} for target {request.target} "
            )
            if command_name == "start" and (
                cmd := self.stateful_node.decode_fsm_arguments(command)
            ):
                fsm_cmd_log += f"with arguments {cmd}"
            elif command_name == "stop":
                fsm_cmd_log += f"for run number {self.runinfo.get('run', 'unknown')}"
            self.log.info(fsm_cmd_log)

            child_list = self.address_target_path(
                request.target,
                request.execute_on_all_subsequent_children_in_path,
            )
            connected_indices, disconnected_indices = (
                self._partition_connected_children(
                    child_list,
                    operation_name=f"execute_fsm_command:{command_name}",
                )
            )
            for i in disconnected_indices:
                response.children.append(
                    ExecuteFSMCommandResponse(
                        token=None,
                        name=child_list[i][0].name,
                        command_name=command_name,
                        fsm_flag=FSMResponseFlag.FSM_FAILED,
                        flag=ResponseFlag.NOT_EXECUTED_NOT_READY,
                    )
                )

            # Extract FSM transition.
            transition = self.stateful_node.get_fsm_transition(command_name)
            self.log.debug(f"FSM transition: {transition}")

            # Check controller readiness.
            if not self.stateful_node.get_ready_state():
                self.log.error(
                    f"Command '{command_name}' not executed: controller is not ready."
                )
                response.fsm_flag = FSMResponseFlag.FSM_FAILED
                response.flag = ResponseFlag.NOT_EXECUTED_NOT_READY
                return response

            # Check if node is in error.
            if self.stateful_node.node_is_in_error():
                self.log.error(
                    f"Command '{command_name}' not executed: node is in error.",
                    extra=self.handlerconf.ERS,
                )
                response.fsm_flag = FSMResponseFlag.FSM_NOT_EXECUTED_IN_ERROR
                return response

            # Check if node is excluded.
            if not self.stateful_node.node_is_included():
                self.log.error(
                    f"Command '{command_name}' not executed: node is excluded."
                )
                response.fsm_flag = FSMResponseFlag.FSM_NOT_EXECUTED_EXCLUDED
                return response

            # Check if transition is possible from current state.
            if not self.stateful_node.can_transition(transition):
                state = self.stateful_node.get_node_operational_state()
                self.log.error(
                    f"Command '{command_name}' not executed: not possible from state '{state}'."
                )
                response.fsm_flag = FSMResponseFlag.FSM_INVALID_TRANSITION
                return response

            # Execute FSM transition on this node.
            if request.target == self.name or request.execute_along_path:
                fsm_args = self.stateful_node.decode_fsm_arguments(command)
                fsm_data = self.stateful_node.prepare_transition(
                    transition=transition,
                    transition_args=fsm_args,
                    transition_data=command.data,
                    ctx=self,
                )

                # If the command publishes to ELisa Logbook, make sure that .dotdrunc.json
                # is present and well formatted
                using_elisa_logbook = "elisa-logbook" in self.fsm_config.get_actions()
                if using_elisa_logbook and command_name in ["start", "drain_dataflow"]:
                    try:
                        get_dotdrunc_json()
                    except (DotDruncJsonIncorrectFormat, DotDruncJsonNotFound) as e:
                        self.log.warning(f"ELisa Logbook entry will not be posted. {e}")

                if command_name == "start":
                    self.controller_publisher(
                        message=RunInfo(
                            run_type=self.runinfo.get("production_vs_test", ""),
                            run_number=self.runinfo.get("run", 0),
                            disable_data_storage=self.runinfo.get(
                                "disable_data_storage", False
                            ),
                            trigger_rate=self.runinfo.get("trigger_rate", 0.0),
                            run_time_at_start=int(
                                self.runinfo.get("run_time_at_start", 0)
                            ),
                            run_time_since_start=0,
                            run_config_file=self.configuration.oks_path,
                            run_config_name=self.configuration.oks_key.session,
                        ),
                        custom_origin=self.custom_origin,
                    )

                # Begin propagating FSM transition to children.
                self.stateful_node.propagate_transition_mark(transition)

                # Child FSMCommands are *NOT THE SAME* as the parent one!
                # TODO: this is quite misleading and error prone. Needs looking into.
                child_command = FSMCommand()
                child_command.CopyFrom(command)
                child_command.data = fsm_data
                child_responses = self.propagate_concurrently(
                    lambda child, target: child.execute_fsm_command(
                        child_command,
                        target,
                        request.execute_along_path,
                        request.execute_on_all_subsequent_children_in_path,
                    ),
                    child_list,
                    indices=connected_indices,
                    failure_response=lambda child: ExecuteFSMCommandResponse(
                        name=child.name,
                        command_name=command_name,
                        fsm_flag=FSMResponseFlag.FSM_FAILED,
                    ),
                )
                response.children.extend(child_responses)

                # Chek if any children response is ServerTimeout
                timeout_children = []
                for child_response in child_responses:
                    for packed_detail in child_response.error.details:
                        detail = error_details_pb2.ErrorInfo()
                        if (
                            packed_detail.Unpack(detail)
                            and detail.domain == "drunc"
                            and (
                                detail.reason == "ServerTimeout"
                                or detail.metadata.get("child_code")
                                == "DEADLINE_EXCEEDED"
                            )
                        ):
                            timeout_children.append(child_response.name)
                            break

                # if any children is in timeout then place the parent in error
                if timeout_children:
                    response.fsm_flag = FSMResponseFlag.FSM_FAILED
                    self.stateful_node.to_error()
                    self._populate_response_error(
                        response,
                        ServerTimeout(
                            f"Timed out on child node(s): {', '.join(timeout_children)}"
                        ),
                        command_name,
                        log_extra=self.handlerconf.ERS,
                    )
                    return response

                # Finish propagating FSM transition to children.
                self.stateful_node.finish_propagating_transition_mark(transition)

                # Start FSM transition on this node.
                self.stateful_node.start_transition_mark(transition)

                # Finish FSM transition on this node.
                self.stateful_node.terminate_transition_mark(transition)

                fsm_data = self.stateful_node.finalise_transition(
                    transition=transition,
                    transition_args=fsm_args,
                    transition_data=fsm_data,
                    ctx=self,
                )

            # Children nodes.
            else:
                child_responses = self.propagate_concurrently(
                    lambda child, target: child.execute_fsm_command(
                        command,
                        target,
                        request.execute_along_path,
                        request.execute_on_all_subsequent_children_in_path,
                    ),
                    child_list,
                    indices=connected_indices,
                    failure_response=lambda child: ExecuteFSMCommandResponse(
                        name=child.name,
                        command_name=command_name,
                        fsm_flag=FSMResponseFlag.FSM_FAILED,
                    ),
                )
                response.children.extend(child_responses)

                failed_children = [
                    child.name
                    for child in response.children
                    if child.fsm_flag == FSMResponseFlag.FSM_FAILED
                ]
                if failed_children:
                    response.fsm_flag = FSMResponseFlag.FSM_FAILED
                    # TODO: decide if we put the parent in error
                    # self.stateful_node.to_error()
                    self.log.error(
                        f"FSM command '{command_name}' failed on: {', '.join(failed_children)}",
                        extra=self.handlerconf.ERS,
                    )
                    return response

            # Finish propagating FSM transition to children.
            self.stateful_node.finish_propagating_transition_mark(transition)

            return response
        except Exception as error:
            self._populate_response_error(
                response, error, command_name, log_extra=self.handlerconf.ERS
            )
            response.fsm_flag = FSMResponseFlag.FSM_FAILED
            return response

    @authentified_and_authorised(action=ActionType.EXPERT, system=SystemType.CONTROLLER)
    @in_control
    @publish_command_time
    def execute_expert_command(
        self,
        request: ExecuteExpertCommandRequest,
        context: ServicerContext,
    ) -> ExecuteExpertCommandResponse:
        response = ExecuteExpertCommandResponse(
            token=None,
            name=self.name,
            fsm_flag=FSMResponseFlag.FSM_EXECUTED_SUCCESSFULLY,
            flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
        )

        try:
            # Parse and validate target.
            request.target = self.parse_target_string(request.target)
        except ValueError:
            response.flag = ResponseFlag.NOT_EXECUTED_BAD_REQUEST_FORMAT
            return response

        # This node.
        response.data = f"'{self.name}' propagated expert command"

        # Children nodes.
        child_list = self.address_target_path(
            request.target,
            request.execute_on_all_subsequent_children_in_path,
        )
        connected_indices, disconnected_indices = self._partition_connected_children(
            child_list,
            operation_name="execute_expert_command",
        )
        child_responses = self.propagate_concurrently(
            lambda child, target: child.execute_expert_command(
                request.json_string,
                target,
                request.execute_along_path,
                request.execute_on_all_subsequent_children_in_path,
            ),
            child_list,
            indices=connected_indices,
            failure_response=lambda child: ExecuteExpertCommandResponse(
                name=child.name,
                fsm_flag=FSMResponseFlag.FSM_FAILED,
            ),
        )
        child_responses.extend(
            [
                ExecuteExpertCommandResponse(
                    token=None,
                    name=child_list[i][0].name,
                    fsm_flag=FSMResponseFlag.FSM_FAILED,
                    flag=ResponseFlag.NOT_EXECUTED_NOT_READY,
                )
                for i in disconnected_indices
            ]
        )
        response.children.extend(child_responses)

        return response

    @authentified_and_authorised(action=ActionType.UPDATE, system=SystemType.CONTROLLER)
    @in_control
    @publish_command_time
    def include(
        self,
        request: IncludeRequest,
        context: ServicerContext,
    ) -> IncludeResponse:
        response = IncludeResponse(
            token=None,
            name=self.name,
            flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
        )

        try:
            # Parse and validate target.
            request.target = self.parse_target_string(request.target)
        except ValueError:
            response.flag = ResponseFlag.NOT_EXECUTED_BAD_REQUEST_FORMAT
            return response

        # Children nodes (ignore exclusion).
        child_list = self.address_target_path(
            request.target,
            request.execute_on_all_subsequent_children_in_path,
            include_excluded_nodes=True,
        )
        connected_indices, disconnected_indices = self._partition_connected_children(
            child_list,
            operation_name="include",
        )
        child_responses = self.propagate_concurrently(
            lambda child, target: child.include(
                target,
                request.execute_along_path,
                request.execute_on_all_subsequent_children_in_path,
            ),
            child_list,
            indices=connected_indices,
            failure_response=lambda child: IncludeResponse(name=child.name),
        )
        # Disconnected children can't be reached via gRPC/REST, but we can still mark
        # them included locally so this controller can route commands to them again.
        for i in disconnected_indices:
            child = child_list[i][0]
            child.included = True
            child_responses.append(
                IncludeResponse(
                    token=None,
                    name=child.name,
                    flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
                )
            )
        response.children.extend(child_responses)

        # This node.
        if request.target == self.name or request.execute_along_path:
            try:
                self.stateful_node.include_node()
            except CannotInclude:
                response.text = f"'{self.name}' is already included"
            else:
                response.text = f"'{self.name}' included"

        return response

    @authentified_and_authorised(action=ActionType.UPDATE, system=SystemType.CONTROLLER)
    @in_control
    @publish_command_time
    def exclude(
        self,
        request: ExcludeRequest,
        context: ServicerContext,
    ) -> ExcludeResponse:
        response = ExcludeResponse(
            token=None,
            name=self.name,
            flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
        )

        try:
            # Parse and validate target.
            request.target = self.parse_target_string(request.target)
        except ValueError:
            response.flag = ResponseFlag.NOT_EXECUTED_BAD_REQUEST_FORMAT
            return response

        # Children nodes (ignore exclusion).
        child_list = self.address_target_path(
            request.target,
            request.execute_on_all_subsequent_children_in_path,
            include_excluded_nodes=True,
        )
        connected_indices, disconnected_indices = self._partition_connected_children(
            child_list,
            operation_name="exclude",
        )
        child_responses = self.propagate_concurrently(
            lambda child, target: child.exclude(
                target,
                request.execute_along_path,
                request.execute_on_all_subsequent_children_in_path,
            ),
            child_list,
            indices=connected_indices,
            failure_response=lambda child: ExcludeResponse(name=child.name),
        )
        # Disconnected children can't be reached via gRPC/REST, but we can still mark
        # them excluded locally so this controller stops routing commands to them.
        for i in disconnected_indices:
            child = child_list[i][0]
            child.included = False
            child_responses.append(
                ExcludeResponse(
                    token=None,
                    name=child.name,
                    flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
                )
            )
        response.children.extend(child_responses)

        # This node.
        if request.target == self.name or request.execute_along_path:
            try:
                self.stateful_node.exclude_node()
            except CannotExclude:
                response.text = f"'{self.name}' is already excluded"
            else:
                response.text = f"'{self.name}' excluded"

        return response

    @authentified_and_authorised(action=ActionType.UPDATE, system=SystemType.CONTROLLER)
    @in_control
    @publish_command_time
    def recompute_status(
        self, request: RecomputeStatusRequest, context: ServicerContext
    ) -> RecomputeStatusResponse:
        response = RecomputeStatusResponse(
            token=None,
            name=self.name,
            flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
        )

        try:
            # Parse and validate target.
            request.target = self.parse_target_string(request.target)
        except ValueError:
            response.flag = ResponseFlag.NOT_EXECUTED_BAD_REQUEST_FORMAT
            return response

        # Children nodes.
        child_list = self.address_target_path(
            request.target,
            request.execute_on_all_subsequent_children_in_path,
        )
        connected_indices, disconnected_indices = self._partition_connected_children(
            child_list,
            operation_name="recompute_status",
        )
        child_responses = self.propagate_concurrently(
            lambda child, target: child.recompute_status(
                target,
                request.execute_along_path,
                request.execute_on_all_subsequent_children_in_path,
            ),
            child_list,
            indices=connected_indices,
            failure_response=lambda child: RecomputeStatusResponse(name=child.name),
        )
        child_responses.extend(
            [
                RecomputeStatusResponse(
                    token=None,
                    name=child_list[i][0].name,
                    flag=ResponseFlag.NOT_EXECUTED_NOT_READY,
                )
                for i in disconnected_indices
            ]
        )
        response.children.extend(child_responses)

        # This node.
        if request.target == self.name or request.execute_along_path:
            # Query status of immediate children only (except excluded).
            child_status_list = self.address_all()
            connected_status_indices, disconnected_status_indices = (
                self._partition_connected_children(
                    child_status_list,
                    operation_name="recompute_status.status",
                )
            )
            child_status_responses = self.propagate_concurrently(
                lambda child, target: child.status(target, False, False),
                child_status_list,
                indices=connected_status_indices,
                failure_response=lambda child: StatusResponse(
                    name=child.name,
                    status=Status(
                        state="error",
                        sub_state="error",
                        in_error=True,
                        included=child.included,
                    ),
                ),
            )
            child_status_responses.extend(
                [
                    StatusResponse(
                        token=None,
                        name=child_status_list[i][0].name,
                        status=Status(
                            state="disconnected",
                            sub_state="disconnected",
                            in_error=child_list[i][0].state.in_error(),
                            included=child_list[i][0].included,
                        ),
                        flag=ResponseFlag.NOT_EXECUTED_NOT_READY,
                    )
                    for i in disconnected_status_indices
                ]
            )

            children_states = set()
            children_sub_states = set()
            children_in_error = False

            for s in child_status_responses:
                if s.flag != ResponseFlag.EXECUTED_SUCCESSFULLY:
                    children_in_error = True
                child_status = s.status
                children_states.add(child_status.state)
                children_sub_states.add(child_status.sub_state)
                if child_status.in_error:
                    children_in_error = True

            children_in_bad_state = (
                children_in_error
                or len(children_states) > 1
                or len(children_sub_states) > 1
            )

            if children_in_bad_state:
                self.log.debug(f"{children_states=}, {children_sub_states=}")
                self.log.warning(
                    "Child nodes are in error or inconsistent state. Going to error."
                )

                # Children are in bad state, so set our state to error.
                self.stateful_node.to_error()

            else:
                state = children_states.pop()
                sub_state = children_sub_states.pop()
                self.log.debug(f"{state=}, {sub_state=}")

                if sub_state == "idle":
                    sub_state = state

                # All is well, so fix our state.
                self.stateful_node.resolve_error()
                self.stateful_node.force_set_node_operational_state(state)
                self.stateful_node.force_set_node_operational_sub_state(sub_state)

        return response

    ##########################################
    ############# Actor commands #############
    ##########################################

    @authentified_and_authorised(action=ActionType.UPDATE, system=SystemType.CONTROLLER)
    @publish_command_time
    def take_control(
        self,
        request: TakeControlRequest,
        context: ServicerContext,
    ) -> TakeControlResponse:
        response = TakeControlResponse(
            token=None,
            name=self.name,
            flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
        )

        try:
            # Parse and validate target.
            request.target = self.parse_target_string(request.target)
        except ValueError:
            response.flag = ResponseFlag.NOT_EXECUTED_BAD_REQUEST_FORMAT
            return response

        text = ""

        # Children nodes (ignore exclusion).
        child_list = self.address_target_path(
            request.target,
            request.execute_on_all_subsequent_children_in_path,
            include_excluded_nodes=True,
        )
        connected_indices, disconnected_indices = self._partition_connected_children(
            child_list,
            operation_name="take_control",
        )
        child_responses = self.propagate_concurrently(
            lambda child, target: child.take_control(
                target,
                request.execute_along_path,
                request.execute_on_all_subsequent_children_in_path,
            ),
            child_list,
            indices=connected_indices,
            failure_response=lambda child: TakeControlResponse(name=child.name),
        )
        child_responses.extend(
            [
                TakeControlResponse(
                    token=None,
                    name=child_list[i][0].name,
                    flag=ResponseFlag.NOT_EXECUTED_NOT_READY,
                )
                for i in disconnected_indices
            ]
        )
        response.children.extend(child_responses)

        # This node.
        if request.target == self.name or request.execute_along_path:
            if self.actor.take_control(request.token) == 0:
                text += f"took control on {self.name}"
            else:
                text += f"Could not take control on {self.name}"

        if any(
            cr.flag
            not in [
                ResponseFlag.EXECUTED_SUCCESSFULLY,
                ResponseFlag.NOT_EXECUTED_NOT_IMPLEMENTED,
            ]
            for cr in child_responses
        ):
            text += ", could not take control of all children"

        if text:
            response.text = text

        return response

    @authentified_and_authorised(action=ActionType.UPDATE, system=SystemType.CONTROLLER)
    @in_control
    @publish_command_time
    def surrender_control(
        self,
        request: SurrenderControlRequest,
        context: ServicerContext,
    ) -> SurrenderControlResponse:
        response = SurrenderControlResponse(
            token=None,
            name=self.name,
            flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
        )

        try:
            # Parse and validate target.
            request.target = self.parse_target_string(request.target)
        except ValueError:
            response.flag = ResponseFlag.NOT_EXECUTED_BAD_REQUEST_FORMAT
            return response

        text = ""

        # Children nodes (ignore exclusion).
        child_list = self.address_target_path(
            request.target,
            request.execute_on_all_subsequent_children_in_path,
            include_excluded_nodes=True,
        )
        connected_indices, disconnected_indices = self._partition_connected_children(
            child_list,
            operation_name="surrender_control",
        )
        child_responses = self.propagate_concurrently(
            lambda child, target: child.surrender_control(
                target,
                request.execute_along_path,
                request.execute_on_all_subsequent_children_in_path,
            ),
            child_list,
            indices=connected_indices,
            failure_response=lambda child: SurrenderControlResponse(name=child.name),
        )
        child_responses.extend(
            [
                SurrenderControlResponse(
                    token=None,
                    name=child_list[i][0].name,
                    flag=ResponseFlag.NOT_EXECUTED_NOT_READY,
                )
                for i in disconnected_indices
            ]
        )
        response.children.extend(child_responses)

        # This node.
        if request.target == self.name or request.execute_along_path:
            if self.actor.surrender_control(request.token) == 0:
                text += f"surrendered control on {self.name}"
            else:
                text += f"Could not surrender control on {self.name}"

        if any(
            cr.flag
            not in [
                ResponseFlag.EXECUTED_SUCCESSFULLY,
                ResponseFlag.NOT_EXECUTED_NOT_IMPLEMENTED,
            ]
            for cr in child_responses
        ):
            text += ", could not surrender control of all children"

        if text:
            response.text = text

        return response

    @authentified_and_authorised(action=ActionType.READ, system=SystemType.CONTROLLER)
    @publish_command_time
    def who_is_in_charge(
        self,
        request: WhoIsInChargeRequest,
        context: ServicerContext,
    ) -> WhoIsInChargeResponse:
        response = WhoIsInChargeResponse(
            token=None,
            name=self.name,
            flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
        )

        try:
            # Parse and validate target.
            request.target = self.parse_target_string(request.target)
        except ValueError:
            response.flag = ResponseFlag.NOT_EXECUTED_BAD_REQUEST_FORMAT
            return response

        # Children nodes (ignore exclusion).
        child_list = self.address_target_path(
            request.target,
            request.execute_on_all_subsequent_children_in_path,
            include_excluded_nodes=True,
        )
        connected_indices, disconnected_indices = self._partition_connected_children(
            child_list,
            operation_name="who_is_in_charge",
        )
        child_responses = self.propagate_concurrently(
            lambda child, target: child.who_is_in_charge(
                target,
                request.execute_along_path,
                request.execute_on_all_subsequent_children_in_path,
            ),
            child_list,
            indices=connected_indices,
            failure_response=lambda child: WhoIsInChargeResponse(name=child.name),
        )
        child_responses.extend(
            [
                WhoIsInChargeResponse(
                    token=None,
                    name=child_list[i][0].name,
                    flag=ResponseFlag.NOT_EXECUTED_NOT_READY,
                )
                for i in disconnected_indices
            ]
        )
        response.children.extend(child_responses)

        # This node.
        if request.target == self.name or request.execute_along_path:
            response.text = self.actor.get_user_name()

        return response

    ##########################################
    ####### Integration test commands ########
    ##########################################

    @authentified_and_authorised(action=ActionType.UPDATE, system=SystemType.CONTROLLER)
    @in_control
    @publish_command_time
    def to_error(
        self,
        request: ToErrorRequest,
        context: ServicerContext,
    ) -> ToErrorResponse:
        """
        Transitions the stateful node to an error state. Used for testing purposes.
        """
        response = ToErrorResponse(
            token=None,
            name=self.name,
            flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
        )
        try:
            # Parse and validate target.
            request.target = self.parse_target_string(request.target)
        except ValueError:
            response.flag = ResponseFlag.NOT_EXECUTED_BAD_REQUEST_FORMAT
            return response

        # Children nodes (ignore exclusion).
        child_list = self.address_target_path(
            request.target,
            request.execute_on_all_subsequent_children_in_path,
            include_excluded_nodes=True,
        )
        connected_indices, disconnected_indices = self._partition_connected_children(
            child_list,
            operation_name="to_error",
        )
        child_responses = self.propagate_concurrently(
            lambda child, target: child.to_error(
                target,
                request.execute_along_path,
                request.execute_on_all_subsequent_children_in_path,
            ),
            child_list,
            indices=connected_indices,
            failure_response=lambda child: ToErrorResponse(name=child.name),
        )
        child_responses.extend(
            [
                ToErrorResponse(
                    token=None,
                    name=child_list[i][0].name,
                    flag=ResponseFlag.NOT_EXECUTED_NOT_READY,
                )
                for i in disconnected_indices
            ]
        )
        response.children.extend(child_responses)

        # This node.
        if request.target == self.name or request.execute_along_path:
            self.stateful_node.to_error()
        self.log.critical(
            f"Error state for this node: {self.stateful_node.node_is_in_error()}"
        )

        self.log.critical(f"Returning to_error response: {response}")
        return response

    @authentified_and_authorised(action=ActionType.READ, system=SystemType.CONTROLLER)
    @publish_command_time
    def send_log(
        self,
        request: SendLogRequest,
        context: ServicerContext,
    ) -> SendLogResponse:
        """
        Logs a message on the server with the specified severity level.

        Args:
            request (SendLogRequest): The request containing the log message, severity level, and target information.
            context (ServicerContext): The gRPC context for the request.

        Returns:
            SendLogResponse: The response indicating the result of the logging operation.

        Raises:
            None
        """
        response = SendLogResponse(
            token=None,
            flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
        )

        try:
            # Parse and validate target.
            request.target = self.parse_target_string(request.target)
        except ValueError:
            response.flag = ResponseFlag.NOT_EXECUTED_BAD_REQUEST_FORMAT
            return response

        execute_on_this_node = request.target == self.name or request.execute_along_path

        # Children nodes (ignore exclusion).
        child_list = self.address_target_path(
            request.target,
            request.execute_on_all_subsequent_children_in_path,
            include_excluded_nodes=True,
        )
        connected_indices, disconnected_indices = self._partition_connected_children(
            child_list,
            operation_name="send_log",
        )
        child_responses = self.propagate_concurrently(
            lambda child, target: child.send_log(
                request.text,
                request.severity,
                request.logger,
                target,
                request.execute_along_path,
                request.execute_on_all_subsequent_children_in_path,
            ),
            child_list,
            indices=connected_indices,
            failure_response=lambda child: SendLogResponse(name=child.name),
        )
        child_responses.extend(
            [
                SendLogResponse(
                    token=None,
                    name=child_list[i][0].name,
                    flag=ResponseFlag.NOT_EXECUTED_NOT_READY,
                )
                for i in disconnected_indices
            ]
        )
        response.children.extend(child_responses)

        # This node.
        if execute_on_this_node:
            if request.logger == LoggerTarget.ECHO:
                self.log.critical("Echo logging is not implemented")
                return SendLogResponse(
                    token=request.token,
                    name=self.name,
                    flag=ResponseFlag.NOT_EXECUTED_NOT_IMPLEMENTED,
                )

            level = request.severity.lower()
            log_method = getattr(self.log, level, self.log.info)
            log_method(request.text)

        return response
