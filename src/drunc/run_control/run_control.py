import abc
import getpass
from dataclasses import asdict, dataclass, fields
from urllib.parse import ParseResult, urlparse

import conffwk
from druncschema.authoriser_pb2 import ActionType, SystemType
from druncschema.common_pb2 import LoggerTarget, SendLogRequest, SendLogResponse
from druncschema.description_pb2 import CommandDescription, Description
from druncschema.process_manager_pb2 import (
    LogLines,
    LogRequest,
    ProcessInstanceList,
    ProcessQuery,
)
from druncschema.request_response_pb2 import Request, ResponseFlag
from druncschema.run_control_pb2 import (
    ConnectToPMRequest,
    ConnectToPMResponse,
    RCBootRequest,
    RCBootResponse,
    RCPrintConfigRequest,
    RCSessionConfigResponse,
    SessionConfiguration,
    ValidateRequest,
    ValidateResponse,
)
from druncschema.run_control_pb2_grpc import RunControlServicer
from grpc import ServicerContext, StatusCode

from drunc.authoriser.configuration import DummyAuthoriserConfHandler
from drunc.authoriser.decorators import authentified_and_authorised
from drunc.authoriser.dummy_authoriser import DummyAuthoriser
from drunc.controller.controller_driver import ControllerDriver
from drunc.exceptions import DruncSetupException
from drunc.process_manager.process_manager_driver import ProcessManagerDriver
from drunc.utils.shell_utils import InterruptedCommand
from drunc.utils.utils import get_logger, log_echo, resolve_localhost_to_hostname


@dataclass
class SessionConfig:
    configuration_file: str = ""
    configuration_id: str = ""
    session_name: str = ""
    valid: bool = False


class RunControl(abc.ABC, RunControlServicer):
    rc_type = "run_control"

    def __init__(self):
        # TODO: This needs to contain the configuration name
        self.log = get_logger("run_control.CONFIGURATION_NAME_run_control")
        self.name = "run_control"  # TODO Skeleton: needs to update
        self.session_config = SessionConfig()
        self.override_logs = True
        self.process_manager_driver: ProcessManagerDriver | None = None
        self.controller_driver: ControllerDriver | None = None

        dach = DummyAuthoriserConfHandler.from_pyobject(
            data=None  # TODO Skeleton: CONFIGURATION NEEDS UPDATING HERE
        )

        self.authoriser = DummyAuthoriser(dach, SystemType.RUN_CONTROL)

        self.commands = [
            CommandDescription(
                name="describe",
                data_type=["request_response_pb2.Request"],
                help="Describe the server and its supported commands.",
                return_type="description_pb2.Description",
            ),
            CommandDescription(
                name="send_log",
                data_type=["common_pb2.SendLogRequest"],
                help="Log a message on the server.",
                return_type="common_pb2.SendLogResponse",
            ),
            CommandDescription(
                name="connect_to_pm",
                data_type=["run_control_pb2.ConnectToPMRequest"],
                help="Connect Run Control to a process manager.",
                return_type="request_response_pb2.Response",
            ),
            CommandDescription(
                name="ps",
                data_type=["process_manager_pb2.ProcessQuery"],
                help="List processes matching the query within the configured session.",
                return_type="process_manager_pb2.ProcessInstanceList",
            ),
            CommandDescription(
                name="set_session_config",
                data_type=["run_control_pb2.SessionConfiguration"],
                help="Update non-empty session settings and reset the valid flag.",
                return_type="run_control_pb2.RCSessionConfigResponse",
            ),
            CommandDescription(
                name="print_session_config",
                data_type=["run_control_pb2.RCPrintConfigRequest"],
                help="Return the current session configuration and valid flag.",
                return_type="run_control_pb2.SessionConfiguration",
            ),
            CommandDescription(
                name="valid",
                data_type=["run_control_pb2.ValidateRequest"],
                help="Set the session configuration valid flag to true without validation.",
                return_type="run_control_pb2.ValidateResponse",
            ),
        ]

    def set_session_config(
        self, request: SessionConfiguration, context: ServicerContext
    ) -> RCSessionConfigResponse:
        self.session_config.valid = False

        for field in fields(self.session_config):
            if field.name == "valid":
                continue
            value = getattr(request, field.name)
            if value:
                setattr(self.session_config, field.name, value)

            # Cant believe we have to do this
            if field.name == "configuration_file":
                self.session_config.configuration_file = (
                    lambda path: (
                        path
                        if path.startswith("oksconflibs:")
                        else f"oksconflibs:{path}"
                    )
                )(self.session_config.configuration_file)

        return RCSessionConfigResponse(
            token=request.token,
            name=self.name,
            flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
        )

    @authentified_and_authorised(
        action=ActionType.READ,
        system=SystemType.RUN_CONTROL,
    )
    def print_session_config(
        self,
        request: RCPrintConfigRequest,
        context: ServicerContext,
    ) -> SessionConfiguration:
        """Return the current session configuration."""
        return SessionConfiguration(
            token=request.token,
            **asdict(self.session_config),
        )

    @authentified_and_authorised(
        action=ActionType.UPDATE,
        system=SystemType.RUN_CONTROL,
    )
    def validate(
        self, request: ValidateRequest, context: ServicerContext
    ) -> ValidateResponse:
        """Set the session configuration valid flag to true."""

        self.session_config.valid = False

        required_fields = ("configuration_file", "configuration_id", "session_name")
        missing = [
            name
            for name in required_fields
            if not getattr(self.session_config, name).strip()
        ]

        if missing:
            message = f"Missing session configuration fields: {', '.join(missing)}"
            self.log.error(message)
            context.abort(StatusCode.INVALID_ARGUMENT, message)

        try:
            db = conffwk.Configuration(self.session_config.configuration_file)
        except Exception as e:
            message = f"Invalid file: {e}"
            self.log.error(message)
            context.abort(StatusCode.INVALID_ARGUMENT, message)

        try:
            db.get_dal(class_name="Session", uid=self.session_config.configuration_id)
        except Exception as e:
            message = f"Some invaild id: {e}"
            self.log.error(message)
            context.abort(StatusCode.INVALID_ARGUMENT, message)

        self.session_config.valid = True
        return ValidateResponse(
            token=request.token,
            name=self.name,
            flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
        )

    def send_log(
        self, request: SendLogRequest, context: ServicerContext
    ) -> SendLogResponse:
        """
        Log a message on the server with the specified severity.

        Args:
            request: SendLogRequest containing the log message and severity.
            context: gRPC ServicerContext (not used).

        Returns:
            SendLogResponse indicating the result of the logging operation.

        Raises:
            None
        """

        response = SendLogResponse(token=None, flag=ResponseFlag.EXECUTED_SUCCESSFULLY)

        # LoggerTarget.MAIN -> the app's real logger, LoggerTarget.ECHO -> drunc.echo
        target_log = self.log if request.logger == LoggerTarget.MAIN else log_echo
        level = request.severity.lower()
        getattr(target_log, level, target_log.info)(request.text)
        return response

    @authentified_and_authorised(action=ActionType.READ, system=SystemType.RUN_CONTROL)
    def describe(self, request: Request, context: ServicerContext) -> Description:
        self.log.info(f"{self.name} running describe")

        # TODO Skeleton: Will obviously need filling up as features pop in
        response = Description(
            type="some name for now",
            name="unnamed",
            info="no info for now",
            session="no session",
            commands=self.commands,
            flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
            token=None,
        )

        return response

    # Almost certianly not a read actiontype..
    @authentified_and_authorised(action=ActionType.READ, system=SystemType.RUN_CONTROL)
    def boot(self, request: RCBootRequest, context: ServicerContext) -> RCBootResponse:
        # workflow:
        """
        1. add a 'valid' in the dataclass
        2. in boot, check if valid is valid. if not, exit and say 'make sure u validate!'
        3. if valid, boot as usual
        """

        if not self.session_config.valid:
            context.abort(
                StatusCode.INVALID_ARGUMENT, "session config not valid! please validate"
            )

        if self.process_manager_driver is None:
            message = "Cannot boot: process manager is not connected"
            self.log.error(message)
            context.abort(StatusCode.INVALID_ARGUMENT, message)

        expected_booted_processes = 0

        # check if we can boot first by diong a ps
        processes = self.process_manager_driver.ps(
            ProcessQuery(user=request.user, session=self.session_config.session_name)
        )

        if len(processes.values) > 0:
            message = (
                f"Cannot boot: session {self.session_config.session_name} already has "
                f"{len(processes.values)} processes running. Please terminate the "
                "existing session first."
            )
            self.log.error(message)
            return RCBootResponse(
                token=request.token,
                name=self.name,
                flag=ResponseFlag.FAILED,
                message=message,
            )

        try:
            results = self.process_manager_driver.boot(
                conf_file=self.session_config.configuration_file,
                conf_id=self.session_config.configuration_id,
                user=request.user,
                session_name=self.session_config.session_name,
                log_level=request.log_level,
                override_logs=request.override_logs,
                sleep_between_app_boot=request.sleep_between_app_boot,
            )

            if results is None:
                message = "Boot request did not return any results."
                self.log.error(message)
                return RCBootResponse(
                    token=request.token,
                    name=self.name,
                    flag=ResponseFlag.FAILED,
                    message=message,
                )
            for result in results:
                expected_booted_processes += 1
                self.log.debug(
                    f"Booting process: {result.values[0].process_description.metadata.name}"
                )
                if not result:
                    break
                self.log.debug(
                    f"'{result.values[0].process_description.metadata.name}' ({result.values[0].uuid.uuid}) started"
                )

        except InterruptedCommand:
            message = "Booting interrupted."
            self.log.warning(message)
            return RCBootResponse(
                token=request.token,
                name=self.name,
                flag=ResponseFlag.FAILED,
                message=message,
            )
        except DruncSetupException as e:
            self.log.error(e)
            return RCBootResponse(
                token=request.token,
                name=self.name,
                flag=ResponseFlag.FAILED,
                message=str(e),
            )

        processes = self.process_manager_driver.ps(
            ProcessQuery(user=request.user, session=self.session_config.session_name)
        )
        if not processes.values:
            message = "No processes found after boot - stopping due to previous errors."
            self.log.debug(message)
            return RCBootResponse(
                token=request.token,
                name=self.name,
                flag=ResponseFlag.FAILED,
                message=message,
            )

        ctrl_address = self.process_manager_driver.controller_address

        if not ctrl_address:
            message = "Controller address not found. Killing Process Manager."
            self.log.error(message)
            session_query = ProcessQuery(session=self.session_config.session_name)
            self.process_manager_driver.kill(session_query)
            return RCBootResponse(
                token=request.token,
                name=self.name,
                flag=ResponseFlag.FAILED,
                message=message,
            )

        self.log.info(f"Creating driver for root controller at '{ctrl_address}'.")

        # Create driver for root controller.
        self.controller_driver = ControllerDriver(ctrl_address, request.token)

        self.log.debug("Controller driver created.")

        try:
            # Check that Controller.describe works.
            ctrl_response = self.controller_driver.describe()
        except Exception as e:
            # TODO: revisit after gRPC error-handling is done.
            message = f"Could not connect to root controller: {e}"
            self.log.error(message)
            session_query = ProcessQuery(session=self.session_config.session_name)
            self.process_manager_driver.kill(session_query)
            return RCBootResponse(
                token=request.token,
                name=self.name,
                flag=ResponseFlag.FAILED,
                message=message,
            )

        self.log.info(f"Connected to controller: {ctrl_response.name}")

        return RCBootResponse(
            token=request.token,
            name=self.name,
            flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
            message="Boot completed successfully.",
        )

    @authentified_and_authorised(action=ActionType.READ, system=SystemType.RUN_CONTROL)
    def connect_to_pm(
        self, request: ConnectToPMRequest, context: ServicerContext
    ) -> ConnectToPMResponse:
        self.log.info("PM address received: %s", request.address)

        address_raw: ParseResult = urlparse(request.address)
        pm_address = str(address_raw.netloc) if address_raw.netloc is not None else ""
        pm_address = resolve_localhost_to_hostname(pm_address)

        self.process_manager_driver = ProcessManagerDriver(pm_address, request.token)

        self.log.debug("made process manager driver")

        # check if describe works
        pm_type = self.process_manager_driver.describe().type
        self.log.info(f"PM connected, type: {pm_type}")

        self.process_manager_driver.send_log(
            f"{getpass.getuser()} connected from run control (!!)"
        )

        # TODO Skeleton: Will obviously need filling up as features pop in
        response = ConnectToPMResponse(
            name="unnamed",
            flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
            token=None,
        )
        return response

    @authentified_and_authorised(action=ActionType.READ, system=SystemType.RUN_CONTROL)
    def ps(
        self, request: ProcessQuery, context: ServicerContext
    ) -> ProcessInstanceList:
        if not self.session_config.valid:
            context.abort(
                StatusCode.INVALID_ARGUMENT, "session config not valid! please validate"
            )

        self.log.info(f"{self.name} running ps")

        request.session = self.session_config.session_name

        if self.process_manager_driver is None:
            message = "Cannot list processes: process manager is not connected"
            self.log.error(message)
            context.abort(StatusCode.INVALID_ARGUMENT, message)

        # Will need cleaning later
        args = f" with request {request}" if request else ""
        msg = f"{getpass.getuser()} sent ps{args} via {self.rc_type}"
        self.process_manager_driver.send_log(msg)

        results = self.process_manager_driver.ps(request)
        return results

    @authentified_and_authorised(action=ActionType.READ, system=SystemType.RUN_CONTROL)
    def logs(self, log_req: LogRequest, context: ServicerContext) -> LogLines | None:
        if not self.session_config.valid:
            context.abort(
                StatusCode.INVALID_ARGUMENT, "session config not valid! please validate"
            )

        self.log.info(f"{self.name} running log")

        log_req.query.session = self.session_config.session_name

        if self.process_manager_driver is None:
            message = "Cannot list processes: process manager is not connected"
            self.log.error(message)
            context.abort(StatusCode.INVALID_ARGUMENT, message)

        result = self.process_manager_driver.logs(log_req, raise_on_error=True)
        return result

    @authentified_and_authorised(action=ActionType.READ, system=SystemType.RUN_CONTROL)
    def terminate(
        self, request: Request, context: ServicerContext
    ) -> ProcessInstanceList:
        if not self.session_config.valid:
            context.abort(
                StatusCode.INVALID_ARGUMENT, "session config not valid! please validate"
            )

        self.log.info(f"{self.name} running terminate")

        # We'll probably need to add more things here in the future
        # but for now this is exactly what the unified shell has
        session_query = ProcessQuery(session=self.session_config.session_name)
        self.log.info(
            f"Terminating session [green]{self.session_config.session_name}[/]"
        )

        if self.process_manager_driver is None:
            message = "Cannot list processes: process manager is not connected"
            self.log.error(message)
            context.abort(StatusCode.INVALID_ARGUMENT, message)

        # Note we're using kill here!
        result = self.process_manager_driver.kill(session_query)

        self.controller_driver = None

        return result
