"""The session manager service."""

import abc
import getpass
import os
import socket
from os import getenv
from pathlib import Path
from threading import Lock
from uuid import uuid4

from conffwk import Configuration
from daqconf.utils import find_free_port
from druncschema.common_pb2 import LoggerTarget, SendLogRequest, SendLogResponse
from druncschema.description_pb2 import CommandDescription, Description

# Absolutely will need to be refactored. I dont want the SM to be dependent on PM stuff
from druncschema.process_manager_pb2 import (
    BootRequest,
    ProcessDescription,
    ProcessMetadata,
    ProcessRestriction,
)
from druncschema.request_response_pb2 import (
    Request,
    ResponseFlag,
)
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
from druncschema.session_manager_pb2_grpc import SessionManagerServicer
from grpc import ServicerContext

from drunc.exceptions import DruncSetupException
from drunc.session_manager.configuration import SessionManagerConfHandler
from drunc.utils.utils import get_logger, log_echo, pid_info_str


class SessionManager(abc.ABC, SessionManagerServicer):
    """Provides a gRPC service to manage and interact with sessions.

    This class implements the server-side session manager logic, used to create
    and manage sessions.
    """

    def __init__(self, name: str, configuration: SessionManagerConfHandler):
        """Create a new session manager instance.

        Args:
            name: The name of the session manager.
            configuration: The configuration handler for the session manager.
        """
        super().__init__()

        self.name = name
        self.configuration = configuration
        self._active_sessions: dict[str, ActiveSession] = {}
        self._active_sessions_lock = Lock()

        # Attributes for the SSH Lifetime manager
        self._run_control_process_uuids: dict[str, str] = {}
        self._run_control_lifetime_manager = None
        self._run_control_lifetime_manager_lock = Lock()

        self.log = get_logger("session_manager", rich_handler=True)
        self.log.debug(pid_info_str())
        self.log.debug("Initialised session manager")

    def prepare_for_serving(self) -> None:
        """Initialise the run-control lifetime manager before serving requests."""
        self._get_run_control_lifetime_manager()

    def shutdown(self) -> None:
        """Stop tracked run controls and shut down their lifetime manager."""
        with self._active_sessions_lock:
            run_control_processes = list(self._run_control_process_uuids.items())

        with self._run_control_lifetime_manager_lock:
            lifetime_manager = self._run_control_lifetime_manager

        if lifetime_manager is None:
            return

        for session_id, process_uuid in run_control_processes:
            try:
                lifetime_manager.kill_process(process_uuid)
                if lifetime_manager.is_process_alive(process_uuid):
                    self.log.error(
                        f"Run control for session '{session_id}' is still running after shutdown."
                    )
                    continue

                with self._active_sessions_lock:
                    session = self._active_sessions.get(session_id)
                    if session is not None and session.HasField("run_control_address"):
                        session.ClearField("run_control_address")
                    self._run_control_process_uuids.pop(session_id, None)
            except Exception as e:
                self.log.error(
                    f"Failed to terminate run control for session '{session_id}': {e}"
                )

        try:
            lifetime_manager.shutdown()
        except Exception as e:
            self.log.error(f"Failed to shut down run-control lifetime manager: {e}")
        finally:
            with self._run_control_lifetime_manager_lock:
                if self._run_control_lifetime_manager is lifetime_manager:
                    self._run_control_lifetime_manager = None

    def describe(self, request: Request, context: ServicerContext) -> Description:
        """Respond with a description of this session manager service.

        Args:
            request: The incoming request (not used).
            context: The gRPC context (not used).

        Returns:
            A response containing the service description.
        """
        self.log.debug(f"{self.name} running describe")

        commands = [
            CommandDescription(
                name="describe",
                data_type=["None"],
                help="List the methods exposed by this endpoint.",
                return_type="description_pb2.Description",
            ),
            CommandDescription(
                name="list_all_sessions",
                data_type=["None"],
                help="List all active sessions.",
                return_type="session_manager_pb2.AllActiveSessions",
            ),
            CommandDescription(
                name="list_all_configs",
                data_type=["None"],
                help="List all available configurations.",
                return_type="session_manager_pb2.AllConfigKeys",
            ),
            CommandDescription(
                name="load_session",
                data_type=["None"],
                help="Load a session based on the provided configuration key.",
                return_type="session_manager_pb2.LoadSessionResponse",
            ),
            CommandDescription(
                name="send_log",
                data_type=["common_pb2.SendLogRequest"],
                help="Log a message on the session manager server.",
                return_type="common_pb2.SendLogResponse",
            ),
        ]

        return Description(
            type="session_manager",
            name=self.name,
            commands=commands,
            flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
            token=None,
        )

    def list_all_sessions(
        self, request: Request, context: ServicerContext
    ) -> AllActiveSessions:
        """Respond with a list of all active sessions.

        Args:
            request: The incoming request (not used).
            context: The gRPC context (not used).

        Returns:
            A response containing all active sessions.
        """
        self.log.debug(f"{self.name} running list_all_sessions")

        with self._active_sessions_lock:
            active_sessions = list(self._active_sessions.values())

        return AllActiveSessions(
            name=self.name,
            token=None,
            active_sessions=active_sessions,
            flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
        )

    def list_all_configs(
        self, request: Request, context: ServicerContext
    ) -> AllConfigKeys:
        """Respond with a list of all available configurations.

        Args:
            request: The incoming request (not used).
            context: The gRPC context (not used).

        Returns:
            A response containing all available configuration keys.
        """
        self.log.debug(f"{self.name} running list_all_configs")

        # Get search paths for available configurations.
        search_paths = getenv("DUNEDAQ_DB_PATH")
        if search_paths is None:
            self.log.error("DUNEDAQ_DB_PATH not set")
            raise DruncSetupException(
                message="DUNEDAQ_DB_PATH",
                details="DUNEDAQ_DB_PATH env variable not set",
            )

        # Find all configuration files.
        config_files: list[Path] = []
        for path in search_paths.split(":"):
            config_glob = Path(path).rglob("*.data.xml")
            config_files.extend(config_glob)

        if not config_files:
            self.log.error("No configuration files found")
            raise DruncSetupException(
                message="Config files",
                details=f"No configuration files found in {search_paths}",
            )

        # Parse all configuration files.
        configs = []
        for file in config_files:
            try:
                config = Configuration(f"oksconflibs:{file}")
            except Exception as e:
                self.log.error(e)
                raise DruncSetupException(
                    message="Config files",
                    details=f"Failed to parse configuration file {file}: {e}",
                )

            # Parse all session configurations in this file.
            try:
                for session_config in config.get_dals("Session"):
                    config_key = ConfigKey(
                        file=file.name,
                        session_id=session_config.id,
                    )
                    configs.append(config_key)
            except Exception as e:
                self.log.error(f"Failed to get DALs from {file}: {e}")
                raise DruncSetupException(
                    message="Session DALs", details=f"DALs missing or invalid in {file}"
                )

        return AllConfigKeys(
            name=self.name,
            token=None,
            config_keys=configs,
            flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
        )

    def send_log(
        self, request: SendLogRequest, context: ServicerContext
    ) -> SendLogResponse:
        """Log a message on the session manager server."""
        target_log = self.log if request.logger == LoggerTarget.MAIN else log_echo
        level = request.severity.lower()
        getattr(target_log, level, target_log.info)(request.text)
        return SendLogResponse(
            token=None, name=self.name, flag=ResponseFlag.EXECUTED_SUCCESSFULLY
        )

    def provision_rc(
        self, request: ProvisionRCRequest, context: ServicerContext
    ) -> ProvisionRCResponse:
        """Start and track a run control for an active session.

        Args:
            request: The request identifying the session.
            context: The gRPC context (not used).

        Returns:
            A response identifying the session and reporting success.
        """
        port = find_free_port(50020, 52000)
        user = getpass.getuser()
        host = "localhost"  # Hardcode localhost for now, configurable is future problem
        advertised_host = socket.gethostname()

        session_id = request.session_id
        with self._active_sessions_lock:
            session = self._active_sessions.get(session_id)

        if session is None:
            raise DruncSetupException(
                message="Unable to boot run control",
                details=f"No active session with ID '{session_id}' found.",
            )
        if session.HasField("run_control_address"):
            raise DruncSetupException(
                message="Unable to boot run control",
                details=f"Run control is already assigned to session with ID '{session_id}'.",
            )

        try:
            from drunc.process_manager.utils import get_rte_script

            rte_script = get_rte_script()
        except DruncSetupException as e:
            log = get_logger("utils.check_rte")
            errmsg = f"[red]Couldn't understand where to find the rte script [/red]. Did you run [green] dbt-build [/green] and [green]dbt-workarea-env[/green]?. {e}"
            log.error(errmsg)
            raise

        process_uuid = str(uuid4())

        environment_names = (
            "DUNEDAQ_DB_PATH",
            "DBT_INSTALL_DIR",
            "DBT_WORKAREA_ENV_SCRIPT_SOURCED",
            "DBT_SETUP_RELEASE_SCRIPT_SOURCED",
            "DUNE_DAQ_BASE_RELEASE",
            "SPACK_RELEASES_DIR",
        )
        environment = {
            name: os.environ[name] for name in environment_names if name in os.environ
        }
        environment["DRUNC_HOST_NAME"] = host

        boot_request = BootRequest(
            token=request.token,
            process_description=ProcessDescription(
                metadata=ProcessMetadata(
                    user=user,
                    session=session.name,
                    name=f"{session.name}-run-control",
                    hostname=host,
                ),
                env=environment,
                executable_and_arguments=[
                    ProcessDescription.ExecAndArgs(exec="source", args=[rte_script]),
                    ProcessDescription.ExecAndArgs(
                        exec="drunc-run-control", args=[str(port)]
                    ),
                ],
                process_execution_directory="/tmp",
                process_logs_path=f"/tmp/drunc-run-control-{process_uuid}.log",
            ),
            process_restriction=ProcessRestriction(allowed_hosts=[host]),
        )
        self._get_run_control_lifetime_manager().start_process(
            process_uuid, boot_request
        )

        with self._active_sessions_lock:
            self._active_sessions[
                session_id
            ].run_control_address = f"{advertised_host}:{port}"
            self._run_control_process_uuids[session_id] = process_uuid

        return ProvisionRCResponse(
            name=session.name,
            token=request.token,
            flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
        )

    def _get_run_control_lifetime_manager(self):
        """Return the shared SSH lifetime manager, creating it if needed."""
        with self._run_control_lifetime_manager_lock:
            if self._run_control_lifetime_manager is None:
                from drunc.processes.ssh_process_lifetime_manager_from_forked_process import (
                    SSHProcessLifetimeManagerShellOnForkedProcess,
                )

                self._run_control_lifetime_manager = (
                    SSHProcessLifetimeManagerShellOnForkedProcess(
                        disable_localhost_host_key_check=True,
                        logger=self.log,
                    )
                )
            return self._run_control_lifetime_manager

    def deprovision_rc(
        self, request: DeprovisionRCRequest, context: ServicerContext
    ) -> DeprovisionRCResponse:
        """Stop a session's run control and remove the active session.

        Args:
            request: The request identifying the session.
            context: The gRPC context (not used).

        Returns:
            A response identifying the session and reporting success.
        """
        session_id = request.session_id
        with self._active_sessions_lock:
            session = self._active_sessions.get(session_id)

        if session is None:
            raise DruncSetupException(
                message="Unable to terminate run control",
                details=f"No active session with ID '{session_id}' found.",
            )
        if not session.HasField("run_control_address"):
            raise DruncSetupException(
                message="Unable to terminate run control",
                details=f"Session with ID '{session_id}' has no run control server.",
            )
        process_uuid = self._run_control_process_uuids.get(session_id)
        if process_uuid is None:
            raise DruncSetupException(
                message="Unable to terminate run control",
                details=f"No tracked run-control process for session with ID '{session_id}'.",
            )

        lifetime_manager = self._get_run_control_lifetime_manager()
        lifetime_manager.kill_process(process_uuid)
        if lifetime_manager.is_process_alive(process_uuid):
            raise DruncSetupException(
                message="Unable to terminate run control",
                details=f"Run control for session with ID '{session_id}' is still running.",
            )

        with self._active_sessions_lock:
            self._active_sessions[session_id].ClearField("run_control_address")
            self._run_control_process_uuids.pop(session_id, None)
            # delete the session from the active sessions
            self._active_sessions.pop(session_id)

        return DeprovisionRCResponse(
            name=session.name,
            token=request.token,
            flag=ResponseFlag.EXECUTED_SUCCESSFULLY,
        )

        # advertises

    def load_session(
        self, request: LoadSessionRequest, context: ServicerContext
    ) -> LoadSessionResponse:
        """Load a session based on the provided configuration key.

        Args:
            request: The incoming request containing the configuration key.
            context: The gRPC context (not used).

        Returns:
            LoadSessionResponse: A response containing loaded session metadata.
        """
        self.log.debug(f"{self.name} running load_session")

        file = request.config_key.file
        session_id = request.config_key.session_id
        self.log.info(f"Loading session: '{session_id}' from file: '{file}'")

        session = ActiveSession(
            name="session_name", user="session_user", config_key=request.config_key
        )

        with self._active_sessions_lock:
            if session_id in self._active_sessions:
                raise DruncSetupException(
                    message="Unable to load session",
                    details=f"Session '{session_id}' already exists.",
                )

            # TODO: Implement the actual session loading logic here.
            # TODO: Set user name and session name (different from session ID).
            # TODO: Store connection URL in `ActiveSession`.

            self._active_sessions[session_id] = session

            return LoadSessionResponse(session=session)
