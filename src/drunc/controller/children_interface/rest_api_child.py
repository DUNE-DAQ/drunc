from __future__ import annotations

import json
import logging
import multiprocessing
import multiprocessing.queues
import os
import queue
import socket
import threading
import time
from collections.abc import Mapping, Sequence
from json import JSONDecodeError
from typing import ClassVar

import requests
import socks  # type: ignore[import-untyped]
from druncschema.common_pb2 import LoggerTarget, SendLogResponse
from druncschema.controller_pb2 import (
    DescribeFSMResponse,
    DescribeResponse,
    ExcludeResponse,
    ExecuteExpertCommandResponse,
    ExecuteFSMCommandResponse,
    FSMCommand,
    FSMResponseFlag,
    IncludeResponse,
    RecomputeStatusResponse,
    Status,
    StatusResponse,
    SurrenderControlResponse,
    TakeControlResponse,
    ToErrorResponse,
    WhoIsInChargeResponse,
)
from druncschema.description_pb2 import Description
from druncschema.request_response_pb2 import ResponseFlag
from flask import Flask, request
from flask_restful import Api  # type: ignore[import-untyped]

from drunc.connectivity_service.client import ConnectivityServiceClient
from drunc.connectivity_service.exceptions import ApplicationLookupUnsuccessful
from drunc.controller.children_interface.child_node import ChildNode
from drunc.controller.children_interface.client_side_state import ClientSideState
from drunc.controller.exceptions import ChildError, ExpertCommandException
from drunc.controller.utils import get_detector_name
from drunc.exceptions import DruncException, DruncSetupException
from drunc.fsm.configuration import FSMConfHandler
from drunc.fsm.core import FSM, FSMDestinationResult, FSMDestinationType
from drunc.grpc_settings import CONTROLLER_POD_IP_ENV
from drunc.utils.configuration import ConfHandler
from drunc.utils.flask_manager import FlaskManager
from drunc.utils.utils import (
    ControlType,
    get_logger,
    get_new_port,
    resolve_localhost_and_127_ip_to_network_ip,
)


class ResponseTimeout(ChildError):
    pass


class NoResponse(ChildError):
    pass


class CouldnotSendCommand(ChildError):
    pass


class ResponseDispatcher(threading.Thread):
    STOP = "RESPONSE_QUEUE_STOP"

    def __init__(self, listener: type[ResponseListener]) -> None:
        threading.Thread.__init__(self)
        self.listener = listener
        self.log = get_logger("controller.child_iface.ResponseDispatcher")

    def run(self) -> None:
        self.log.debug("ResponseDispatcher starting to run")

        while True:
            r = self.listener.queue.get()
            self.log.debug(f"ResponseDispatcher got the following answer: {r}")
            if r == self.STOP:
                self.log.debug("ResponseDispatcher STOP")
                break
            if not isinstance(r, dict) or not all(
                isinstance(key, str) for key in r
            ):
                raise DruncException(f"Invalid response notification: {r}")
            self.listener.notify(r)

    def stop(self) -> None:
        self.listener.queue.put_nowait(self.STOP)
        self.join()

    def __str__(self) -> str:
        return "ResponseDispatcher"


class AppCommander:
    def __init__(
        self,
        app_name: str,
        app_host: str,
        app_port: int,
        response_host: str,
        response_port: int,
        proxy_host: str | None = None,
        proxy_port: int | None = None,
    ) -> None:
        self.app_host = app_host
        self.app_port = app_port
        self.response_host = response_host
        self.response_port = response_port
        self.proxy_host = proxy_host
        self.proxy_port = proxy_port

        self.app = app_name
        self.log = get_logger(f"controller.core.{self.app}-commander")
        self.app_url = f"http://{self.app_host}:{self.app_port}/command"

        self.response_queue: queue.Queue[dict[str, object]] = queue.Queue()
        self.sent_cmd: str | None = None

    def notify(self, response: dict[str, object]) -> None:
        self.response_queue.put(response)

    def ping(self) -> bool:
        self.log.debug(f"Pinging '{self.app}'")
        if self.proxy_host and self.proxy_port:
            self.log.debug(f"Proxy: '{self.proxy_host}:{self.proxy_port}'")
        self.log.debug(f"App: '{self.app_host}:{self.app_port}'")

        s: socket.socket
        if not self.proxy_host and not self.proxy_port:
            self.log.debug("NO proxy setup")
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        else:
            self.log.debug("Proxy setup")
            proxy_socket = socks.socksocket(socket.AF_INET, socket.SOCK_STREAM)
            proxy_socket.set_proxy(socks.SOCKS5, self.proxy_host, self.proxy_port)
            s = proxy_socket
            s.settimeout(1)
        n_tries = 2

        for i_try in range(n_tries):
            try:
                s.connect((self.app_host, self.app_port))
                s.shutdown(2)
                self.log.debug(f"'{self.app}' pings")
                return True

            except Exception as e:
                self.log.error(f"'{self.app}' does not ping, reason: '{e!s}'")
                if i_try == n_tries - 1:
                    return False
        return False

    def send_app_command(
        self,
        cmd_id: str,
        module_data: Mapping[str, object],
        entry_state: str,
        exit_state: str,
    ) -> None:
        # here we go again...
        # module_data = {"modules": [{"data": cmd_data, "match": ""}]}

        cmd = {
            "id": cmd_id,
            "data": module_data,
            "entry_state": entry_state,
            "exit_state": exit_state,
        }
        self.log.debug(json.dumps(cmd, sort_keys=True, indent=2))

        headers = {
            "content-type": "application/json",
            "X-Answer-Port": str(self.response_port),
        }
        if self.response_host is not None:
            headers["X-Answer-Host"] = self.response_host

        self.log.debug(headers)

        n_tries = 2
        for i_try in range(n_tries):
            try:
                ack = requests.post(
                    self.app_url,
                    data=json.dumps(cmd),
                    headers=headers,
                    timeout=1.0,
                    proxies=(
                        {
                            "http": f"socks5h://{self.response_host}:{self.response_port}",
                            "https": f"socks5h://{self.response_host}:{self.response_port}",
                        }
                        if self.proxy_host
                        else None
                    ),
                )
                break
            except requests.ConnectionError as e:
                self.log.error(f"Connection error to {self.app_url}: {e}")
                if i_try == n_tries - 1:
                    raise CouldnotSendCommand(
                        f"Connection error to {self.app_url}"
                    ) from e
                else:
                    self.log.error("Trying again...")

        self.log.debug(f"Ack to {self.app}: {ack.status_code}")
        self.sent_cmd = cmd_id

    def check_response(self, timeout: int = 0) -> dict[str, object]:
        """Check if a response is present in the queue

        Args:
            timeout (int, optional): Timeout in seconds

        Returns:
            dict: Command response is json

        Raises:
            NoResponse: Description
            ResponseTimeout: Description

        """
        try:
            # self.log.info(f"Checking for answers from {self.app} {self.sent_cmd}")
            r = self.response_queue.get(block=(timeout > 0), timeout=timeout)
            self.log.info(f"Received reply from {self.app} to {self.sent_cmd}")
            self.sent_cmd = None

        except queue.Empty:
            self.log.info(f"Queue empty! {self.app} to {self.sent_cmd}")
            if not timeout:
                raise NoResponse(
                    f"No response available from {self.app} for command {self.sent_cmd}"
                )
            else:
                self.log.error(
                    f"Timeout while waiting for a reply from {self.app} for command {self.sent_cmd}"
                )
                raise ResponseTimeout(
                    f"Timeout while waiting for a reply from {self.app} for command {self.sent_cmd}"
                )
        return r


class ResponseListener:
    _instance: ClassVar[ResponseListener | None] = None
    manager: ClassVar[FlaskManager | None] = None
    app: ClassVar[Flask]
    api: ClassVar[object]
    port: ClassVar[int]
    queue: ClassVar[multiprocessing.queues.Queue[object]]
    handlers: ClassVar[dict[str, AppCommander]]
    dispatcher: ClassVar[ResponseDispatcher]
    log: ClassVar[logging.Logger]
    _lock: ClassVar[threading.Lock] = threading.Lock()

    def __init__(self) -> None:
        raise DruncSetupException("Call get() instead")

    @classmethod
    def get(cls) -> ResponseListener:
        with cls._lock:
            if cls._instance is None:
                cls._instance = cls.__new__(cls)
                cls.port = get_new_port()
                cls.app = Flask("response-listener")
                cls.api = Api(cls.app)
                cls.queue = multiprocessing.Queue()
                cls.handlers = {}

                cls.dispatcher = ResponseDispatcher(cls)
                cls.dispatcher.start()

                def index() -> str:
                    log = get_logger("controller.child_iface.ResponseListener")
                    json = request.get_json(force=True)
                    log.debug(f"Received {json}")
                    # enqueue command reply
                    cls.queue.put(json)
                    log.debug(f"Queue size {cls.queue.qsize()}")
                    log.debug(f"Queue pointer {cls.queue}")
                    return "Response received"

                def get() -> str:
                    return "ready"

                cls.app.add_url_rule("/response", "index", index, methods=["POST"])
                cls.app.add_url_rule("/", "get", get, methods=["GET"])
                cls.manager = FlaskManager(
                    port=cls.port, app=cls.app, name="response-listener-flaskmanager"
                )
                cls.manager.start()
                while not cls.manager.is_ready():
                    time.sleep(0.1)

        return cls._instance

    @classmethod
    def exists(cls) -> bool:
        return cls._instance is not None

    @classmethod
    def get_port(cls) -> int:
        return cls.port

    @classmethod
    def __del__(cls) -> None:
        cls.terminate()

    @classmethod
    def terminate(cls) -> None:
        cls.queue.close()
        cls.queue.join_thread()
        if cls.manager:
            cls.manager.stop()

    @classmethod
    def register(cls, app: str, handler: AppCommander) -> None:
        """Register a new notification handler

        :param      app:           The application
        :type       app:           str
        :param      handler:       The handler
        :type       handler:       { type_description }

        :rtype:     None

        :raises     RuntimeError:  { exception_description }
        """
        if app in cls.handlers:
            raise DruncSetupException(
                f"Handler already registered with notification listerner for app {app}"
            )

        cls.handlers[app] = handler

    @classmethod
    def unregister(cls, app: str) -> None:
        """De-register a notification handler

        Args:
            app (str): application name

        """
        if app not in cls.handlers:
            raise DruncException(f"No handler registered for app {app}")
        del cls.handlers[app]

    @classmethod
    def notify(cls, reply: dict[str, object]) -> None:
        if "appname" not in reply:
            raise DruncException(f"No 'appname' field in reply {reply}")

        app = reply["appname"]

        if app not in cls.handlers:
            cls.log.warning(f"Received notification for unregistered app '{app}'")
            return

        cls.handlers[app].notify(reply)


"""
This is a very simple FSM, because it doesn't exist on the server side (appfwk),
and hence cannot be figured from there
"""


class RESTAPIChildNodeConfHandler(ConfHandler):
    """Handler for REST API child node configuration."""

    id: str | None
    exposes_service: Sequence[object]
    runs_on: object | None
    proxy: tuple[str | None, str | int | None]
    _raw: object

    def _post_process_oks(self) -> None:
        raw = self._raw_data
        # Flatten attributes that are always accessed from outside
        self.id = getattr(raw, "id", None)
        self.exposes_service = getattr(raw, "exposes_service", [])
        self.runs_on = getattr(raw, "runs_on", None)
        self.proxy = getattr(raw, "proxy", (None, None))
        # Pass through any other attributes callers may inspect dynamically
        self._raw = raw

    def get_host_port(self) -> tuple[str, int]:
        for service in self.exposes_service:
            if self.id is not None and self.id + "_control" in getattr(service, "id"):
                host: str = getattr(getattr(self.runs_on, "runs_on"), "id")
                port: int = getattr(service, "port")
                return host, port
        raise DruncSetupException(
            f"REST API child node {self.id} does not expose a control service"
        )


class RESTAPIChildNode(ChildNode):
    def __init__(
        self,
        name: str,
        configuration: RESTAPIChildNodeConfHandler,
        uri: str,
        fsm_configuration: FSMConfHandler,
        connectivity_service: ConnectivityServiceClient | None = None,
    ):
        super().__init__(name, ControlType.REST_API)
        self._state = ClientSideState()
        self.configuration = configuration
        self.fsm_configuration = fsm_configuration
        self.connectivity_service = connectivity_service
        if fsm_configuration:
            fsmch = FSMConfHandler.from_pyobject(data=fsm_configuration)
            self.fsm = FSM(conf=fsmch)

        # On K8s the root controller runs off hostNetwork (NodePort service), so
        # its hostname is the pod name, which the daq_application pods (on
        # hostNetwork) cannot resolve. The K8s PM sets its pod IP for that case:
        # advertise it for the reply instead.
        response_listener_host = (
            os.environ.get(CONTROLLER_POD_IP_ENV) or socket.gethostname()
        )
        self.response_listener = ResponseListener.get()

        self.app_host, app_port = uri.split(":")
        self.app_port = int(app_port)
        if self.app_port == 0:
            raise DruncSetupException(
                f"Application {name} does not expose a control service in the configuration, or has not advertised itself to the application registry service, or the application registry service is not reachable."
            )

        proxy_host, proxy_port = self.configuration.proxy
        proxy_port = int(proxy_port) if proxy_port is not None else None

        self.commander = AppCommander(
            app_name=self.name,
            app_host=self.app_host,
            app_port=self.app_port,
            response_host=response_listener_host,
            response_port=self.response_listener.get_port(),
            proxy_host=proxy_host,
            proxy_port=proxy_port,
        )

        self.response_listener.register(self.name, self.commander)

    @property
    def state(self) -> ClientSideState:
        return self._state

    def __str__(self) -> str:
        return f"'{self.name}@{self.app_host}:{self.app_port}' (type {self.node_type})"

    def get_endpoint(self) -> str:
        return f"rest://{self.app_host}:{self.app_port}"

    def terminate(self) -> None:
        pass

    def _resolve_rest_uri_from_connectivity_service(self) -> str | None:
        """Resolve REST child control URI with a single quick connectivity lookup."""
        if not self.connectivity_service:
            return None

        try:
            uris = self.connectivity_service.resolve(
                self.name + "_control",
                "RunControlMessage",
                ntries=1,
            )
        except ApplicationLookupUnsuccessful as e:
            self.log.warning(
                f"Could not resolve REST URI for '{self.name}' from connectivity service: {e}"
            )
            return None
        except Exception as e:
            self.log.warning(
                f"Unexpected error while resolving REST URI for '{self.name}': {e}"
            )
            return None

        if len(uris) != 1:
            self.log.warning(
                f"Could not resolve unique REST URI for '{self.name}', got response {uris}"
            )
            return None

        uri = uris[0].get("uri", "")
        if not isinstance(uri, str) or not uri.startswith("rest://"):
            self.log.warning(
                f"Connectivity service reported non-REST URI for '{self.name}': {uri}"
            )
            return None

        return resolve_localhost_and_127_ip_to_network_ip(uri.removeprefix("rest://"))

    def _refresh_endpoint_from_connectivity_service(self) -> bool:
        if not self.connectivity_service:
            return False

        uri = self._resolve_rest_uri_from_connectivity_service()
        if not uri:
            return False

        if uri == f"{self.app_host}:{self.app_port}":
            return False

        try:
            app_host, app_port_str = uri.split(":")
            app_port = int(app_port_str)
        except (TypeError, ValueError) as e:
            self.log.warning(
                f"Invalid REST endpoint '{uri}' for '{self.name}' from connectivity service: {e}"
            )
            return False

        self.log.info(
            f"Updating REST endpoint for '{self.name}' from {self.app_host}:{self.app_port} to {app_host}:{app_port}"
        )
        self.app_host = app_host
        self.app_port = app_port
        self.commander.app_host = app_host
        self.commander.app_port = app_port
        self.commander.app_url = f"http://{app_host}:{app_port}/command"
        return True

    def check_connection(self) -> bool:
        if bool(self.commander.ping()):
            return True

        # REST apps can restart on a different dynamic port; refresh endpoint and retry.
        if not self._refresh_endpoint_from_connectivity_service():
            return False

        return bool(self.commander.ping())

    def status(
        self,
        target: str = "",
        execute_along_path: bool = False,
        execute_on_all_subsequent_children_in_path: bool = True,
    ) -> StatusResponse:
        status = Status(
            state=self.state.get_operational_state(),
            sub_state=(
                "idle" if not self.state.get_executing_command() else "executing_cmd"
            ),
            in_error=self.state.in_error(),
            included=self.included,
        )

        response = StatusResponse(
            name=self.name,
            status=status,
            children=[],
            flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
        )

        return response

    def describe(
        self,
        target: str = "",
        execute_along_path: bool = False,
        execute_on_all_subsequent_children_in_path: bool = True,
    ) -> DescribeResponse:
        response = DescribeResponse(
            token=None,
            name=self.name,
            flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
        )

        description = Description(
            endpoint=self.get_endpoint(),
            session=os.getenv("DUNEDAQ_SESSION"),
            flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
        )

        if self.configuration is not None:
            if detector_name := get_detector_name(self.configuration):
                description.info = detector_name
            raw = self.configuration._raw
            application_name = getattr(raw, "application_name", None)
            if isinstance(application_name, str):
                application_id = getattr(raw, "id", None)
                if isinstance(application_id, str):
                    description.type = application_name
                    description.name = application_id
            else:
                controller = getattr(raw, "controller", None)
                controller_application_name = getattr(
                    controller, "application_name", None
                )
                controller_id = getattr(controller, "id", None)
                if isinstance(controller_application_name, str) and (isinstance(
                    controller_id, str)
                ):
                    description.type = controller_application_name
                    description.name = controller_id

        response.description.CopyFrom(description)

        return response

    def describe_fsm(
        self,
        target: str = "",
        execute_along_path: bool = False,
        execute_on_all_subsequent_children_in_path: bool = True,
        key: str = "",
    ) -> DescribeFSMResponse:
        return DescribeFSMResponse(
            token=None,
            name=self.name,
            flag=ResponseFlag.NOT_EXECUTED_NOT_IMPLEMENTED,
        )

    def execute_fsm_command(
        self,
        command: FSMCommand,
        target: str = "",
        execute_along_path: bool = False,
        execute_on_all_subsequent_children_in_path: bool = True,
    ) -> ExecuteFSMCommandResponse:
        command_name = command.command_name
        response = ExecuteFSMCommandResponse(
            token=None,
            name=self.name,
            command_name=command_name,
            fsm_flag=FSMResponseFlag.FSM_EXECUTED_SUCCESSFULLY,
            flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
        )

        # Don't execute command if we are excluded.
        if self.state.excluded():
            response.fsm_flag = FSMResponseFlag.FSM_NOT_EXECUTED_EXCLUDED
            response.flag = ResponseFlag.EXECUTED_SUCCESSFULLY
            return response

        try:
            module_data = json.loads(command.data if command.data else "{}")
        except JSONDecodeError as e:
            self.log.error(f"Error parsing JSON command data: {e}")
            response.fsm_flag = FSMResponseFlag.FSM_FAILED
            response.flag = ResponseFlag.NOT_EXECUTED_BAD_REQUEST_FORMAT
            return response

        cmd_data = {"modules": [{"data": module_data, "match": ""}]}
        entry_state = self.state.get_operational_state()
        transition = self.fsm.get_transition(command_name)
        destination_state_result: FSMDestinationResult = self.fsm.get_destination_state(
            entry_state, transition
        )

        if (
            destination_state_result.destination_type == FSMDestinationType.VALID
            and destination_state_result.destination_state is not None
        ):
            exit_state = destination_state_result.destination_state
        elif (
            destination_state_result.destination_type
            == FSMDestinationType.DESTINATION_IS_SOURCE
            and destination_state_result.destination_state is not None
        ):
            self.log.debug(
                f"Transition {transition} is a self-loop or has no destination,"
                f"treating it as a source -> source transition"
            )
            exit_state = destination_state_result.destination_state
        else:
            self.log.info(
                f"The transition {transition} corresponding to the command {command_name}"
                f" is not valid from current state '{entry_state}', or the transition was"
                f" not found in the FSM configuration"
            )
            response.fsm_flag = FSMResponseFlag.FSM_INVALID_TRANSITION
            response.flag = ResponseFlag.NOT_EXECUTED_NOT_IMPLEMENTED
            return response

        self.state.executing_command_mark()
        self.log.info(f"Sending '{command_name}' to '{self.name}'")

        try:
            self.commander.send_app_command(
                cmd_id=command_name,
                module_data=cmd_data,
                entry_state=entry_state.upper(),
                exit_state=exit_state.upper(),
            )
            self.log.debug(f"Sent '{command_name}' to '{self.name}'")

            r = self.commander.check_response(150)
            self.log.debug(f"Got response from '{command_name}' to '{self.name}'")

            response.data = json.dumps(r)

            if not r["success"]:
                # The RPC was successful, but the FSM command was not.
                self.log.error(r["result"])
                self.state.to_error()
                response.fsm_flag = FSMResponseFlag.FSM_FAILED
                return response

        except Exception as e:
            self.log.error(f"Got error from '{command_name}' to '{self.name}': {e!s}")
            self.state.to_error()
            response.fsm_flag = FSMResponseFlag.FSM_FAILED
            response.flag = ResponseFlag.UNHANDLED_EXCEPTION_THROWN
            return response

        self.state.end_command_execution_mark()
        self.state.new_operational_state(exit_state)

        return response

    def execute_expert_command(
        self,
        json_string: str,
        target: str = "",
        execute_along_path: bool = False,
        execute_on_all_subsequent_children_in_path: bool = True,
    ) -> ExecuteExpertCommandResponse:
        response = ExecuteExpertCommandResponse(
            token=None,
            name=self.name,
            fsm_flag=FSMResponseFlag.FSM_EXECUTED_SUCCESSFULLY,
            flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
        )

        try:
            data_dict = json.loads(json_string)
        except JSONDecodeError as e:
            self.log.error(f"Error parsing JSON command data: {e}")
            response.fsm_flag = FSMResponseFlag.FSM_FAILED
            response.flag = ResponseFlag.NOT_EXECUTED_BAD_REQUEST_FORMAT
            return response

        example = json.dumps(
            {
                "data": {"modules": [{"data": {"duration": 100}, "match": ""}]},
                "entry_state": "RUNNING",
                "exit_state": "RUNNING",
                "id": "record",
            },
            indent=4,
        )
        if (
            "id" not in data_dict
            or "data" not in data_dict
            or "entry_state" not in data_dict
            or "exit_state" not in data_dict
        ):
            raise ExpertCommandException(
                f"Invalid format for expert command: format should be: {example}, you provided {json_string}"
            )

        command_name = data_dict["id"]
        cmd_data = data_dict["data"]
        entry_state = data_dict["entry_state"].upper()
        exit_state = data_dict["exit_state"].upper()

        if entry_state != exit_state:
            raise ExpertCommandException(
                f"'entry_state' and 'exit_state' must be the same, provided entry_state='{data_dict['entry_state']}' and exit_state='{data_dict['exit_state']}'"
            )

        current_state = self.state.get_operational_state().upper()

        if entry_state not in [current_state, "ANY", "ALL", "", ".*"]:
            raise ExpertCommandException(
                f"Invalid 'entry_state', according to the command the system should be '{data_dict['entry_state']}', application is in state '{current_state}'"
            )

        self.log.info(f"Sending '{command_name}' to '{self.name}'")

        try:
            self.commander.send_app_command(
                cmd_id=command_name,
                module_data=cmd_data,
                entry_state=entry_state,
                exit_state=exit_state,
            )
            self.log.debug(f"Sent '{command_name}' to '{self.name}'")

            r = self.commander.check_response(150)
            self.log.debug(f"Got response from '{command_name}' to '{self.name}'")

            response.data = json.dumps(r)

            if not r["success"]:
                # The RPC was successful, but the FSM command was not.
                self.log.error(r["result"])
                self.state.to_error()
                response.fsm_flag = FSMResponseFlag.FSM_FAILED
                return response

        except Exception as e:
            self.log.error(f"Got error from '{command_name}' to '{self.name}': {e!s}")
            self.state.to_error()
            response.fsm_flag = FSMResponseFlag.FSM_FAILED
            response.flag = ResponseFlag.UNHANDLED_EXCEPTION_THROWN
            return response

        return response

    def include(
        self,
        target: str = "",
        execute_along_path: bool = False,
        execute_on_all_subsequent_children_in_path: bool = True,
    ) -> IncludeResponse:
        self.included = True
        self.state.include()
        return IncludeResponse(
            token=None,
            name=self.name,
            text=f"'{self.name}' included",
            flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
        )

    def exclude(
        self,
        target: str = "",
        execute_along_path: bool = False,
        execute_on_all_subsequent_children_in_path: bool = True,
    ) -> ExcludeResponse:
        self.included = False
        self.state.exclude()
        return ExcludeResponse(
            token=None,
            name=self.name,
            text=f"'{self.name}' excluded",
            flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
        )

    def recompute_status(
        self,
        target: str = "",
        execute_along_path: bool = False,
        execute_on_all_subsequent_children_in_path: bool = True,
    ) -> RecomputeStatusResponse:
        return RecomputeStatusResponse(
            token=None,
            name=self.name,
            flag=ResponseFlag.NOT_EXECUTED_NOT_IMPLEMENTED,
        )

    def take_control(
        self,
        target: str = "",
        execute_along_path: bool = False,
        execute_on_all_subsequent_children_in_path: bool = True,
    ) -> TakeControlResponse:
        return TakeControlResponse(
            token=None,
            name=self.name,
            flag=ResponseFlag.NOT_EXECUTED_NOT_IMPLEMENTED,
        )

    def surrender_control(
        self,
        target: str = "",
        execute_along_path: bool = False,
        execute_on_all_subsequent_children_in_path: bool = True,
    ) -> SurrenderControlResponse:
        return SurrenderControlResponse(
            token=None,
            name=self.name,
            flag=ResponseFlag.NOT_EXECUTED_NOT_IMPLEMENTED,
        )

    def who_is_in_charge(
        self,
        target: str = "",
        execute_along_path: bool = False,
        execute_on_all_subsequent_children_in_path: bool = True,
    ) -> WhoIsInChargeResponse:
        return WhoIsInChargeResponse(
            token=None,
            name=self.name,
            flag=ResponseFlag.NOT_EXECUTED_NOT_IMPLEMENTED,
        )

    def to_error(
        self,
        target: str = "",
        execute_along_path: bool = False,
        execute_on_all_subsequent_children_in_path: bool = True,
    ) -> ToErrorResponse:
        self.state.to_error()
        return ToErrorResponse(
            token=None,
            name=self.name,
            flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
        )

    def send_log(
        self,
        text: str,
        severity: str = "INFO",
        logger: LoggerTarget.ValueType = LoggerTarget.MAIN,
        target: str = "",
        execute_along_path: bool = False,
        execute_on_all_subsequent_children_in_path: bool = True,
    ) -> SendLogResponse:
        """
        Log a message on the server with the specified severity.

        Right now, this is not implemented in the daq_applications. It is unlikely that
        this will be implemented, thus this simply returns the correctly formatted
        message with a NOT_EXECUTED_NOT_IMPLEMENTED flag.

        Args:
            text (str): The message to log.
            severity (str): The severity level of the log message (default: "INFO").
            target (str): The target for the log message (default: "").
            execute_along_path (bool): Whether to execute along the path (default: False).
            execute_on_all_subsequent_children_in_path (bool): Whether to execute on all subsequent children in the path (default: True).

        Returns:
            SendLogResponse: The response from the server after logging the message.
        """
        return SendLogResponse(
            token=None,
            name=self.name,
            flag=ResponseFlag.NOT_EXECUTED_NOT_IMPLEMENTED,
        )
