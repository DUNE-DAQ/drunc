from __future__ import annotations

import concurrent
import getpass
import os
import signal
import sys
import types
from collections.abc import Callable
from multiprocessing.sharedctypes import Synchronized
from multiprocessing.synchronize import Event

import click
import grpc
from daqpytools.logging import HandlerType, add_handler, logging_log_levels
from druncschema.process_manager_pb2_grpc import add_ProcessManagerServicer_to_server

from drunc.exceptions import DruncSetupException
from drunc.grpc_settings import (
    MANAGER_SERVER_GRPC_CONFIG,
    MANAGER_SERVER_GRPC_MAX_WORKERS,
)
from drunc.process_manager.configuration import (
    ProcessManagerConfHandler,
    ProcessManagerRunningMode,
    get_process_manager_configuration,
    validate_pm_config,
)
from drunc.process_manager.process_manager import ProcessManager
from drunc.process_manager.utils import get_log_path
from drunc.utils.configuration import ConfTypes, parse_conf_url
from drunc.utils.grpc_utils import RichErrorServerInterceptor
from drunc.utils.shell_utils import check_and_cd_execution_path
from drunc.utils.utils import (
    get_logger,
    get_root_logger,
    parent_death_pact,
    resolve_localhost_and_127_ip_to_network_ip,
)

_cleanup_coroutines: list[Callable[[], None]] = []


def run_pm(
    pm_conf: str,
    pm_address: str,
    log_level: str,
    override_logs: bool,
    log_path: str | None = None,
    ready_event: Event | None = None,
    signal_handler: Callable[[], None] | None = None,
    generated_port: Synchronized[int] | None = None,
    running_mode: ProcessManagerRunningMode = ProcessManagerRunningMode.Unknown,
    execution_path: str | None = None,
) -> None:
    appName = "process_manager"
    log = get_logger(logger_name=appName, rich_handler=True)

    log.debug("Running [green]run_pm[/green]")
    if signal_handler is not None:
        signal_handler()

    parent_death_pact()  # If the parent dies (for example unified shell), we die too

    # Check the execution path is a writable directory, switch to it if it is
    check_and_cd_execution_path(log, execution_path)

    log.debug(f"Validating process_manager configuration: {pm_conf}")
    if not validate_pm_config(pm_conf):
        log.error("Process manager configuration validation failed. Exiting.")
        sys.exit(1)
    log.debug("Process manager configuration is valid.")

    conf_path, conf_type = parse_conf_url(pm_conf)
    path_or_url = conf_path.split(":")[1]

    if conf_type == ConfTypes.JsonFileName:
        pmch = ProcessManagerConfHandler.from_json(
            path=path_or_url,
            log_path=log_path or "",
        )
    else:
        pmch = ProcessManagerConfHandler.from_pyobject(data=path_or_url)

    log_path = get_log_path(
        user=getpass.getuser(),
        session_name=pmch.pm_type.name,
        application_name=appName,
        override_logs=override_logs,
        app_log_path=log_path or "",
    )

    # Logger has been added to process_manager, so everything will be logged
    add_handler(log, HandlerType.File, True, path=log_path)

    for key, value in pmch.environment.items():
        os.environ[key] = value

    pm = ProcessManager.get(pmch, name="process_manager")
    log.debug("Setup up ProcessManager")
    pm.set_running_mode(running_mode)

    server: grpc.Server | None = None

    def serve(address: str) -> None:
        address = resolve_localhost_and_127_ip_to_network_ip(address)
        log.debug("serve called")
        if not address:
            raise DruncSetupException(
                "The address on which to expect commands/send status wasn't specified"
            )
        nonlocal server
        server = grpc.server(
            concurrent.futures.ThreadPoolExecutor(
                max_workers=MANAGER_SERVER_GRPC_MAX_WORKERS
            ),
            options=MANAGER_SERVER_GRPC_CONFIG,
            interceptors=[RichErrorServerInterceptor()],
        )
        add_ProcessManagerServicer_to_server(pm, server)
        port = server.add_insecure_port(address)
        if generated_port is not None:
            generated_port.value = port

        server.start()
        host = address.split(":")[0]
        log.info(
            f"process_manager communicating through address [bold green]{host}:{port}[/bold green]"
        )  # bold as part of the address was already formatting, couldn't figure out why

        _cleanup_coroutines.append(server_shutdown)
        if ready_event is not None:
            ready_event.set()
        server.wait_for_termination()

    def server_shutdown() -> None:
        """
        Cleanly shuts down the gRPC server.

        Shuts down the server with 1 seconds of grace period. During the grace period,
        the server won't accept new connections and allow existing RPCs to continue
        within the grace period.
        """

        nonlocal server
        if server:
            log.info("Shutting down the process manager server")
            server.stop(1)
            server = None
        return

    def handle_sigterm(signum: int, frame: types.FrameType | None) -> None:
        """
        Handle the SIGTERM signal to gracefully shut down the server.

        Args:
            signum: The signal number.
            frame: The current stack frame (not used).
        """

        log.debug("SIGTERM received, shutting down server...")
        server_shutdown()
        return

    # Register the SIGTERM handler to gracefully shut down the server
    signal.signal(signal.SIGTERM, handle_sigterm)

    try:
        log.debug("Serving process_manager")
        serve(pm_address)
    except Exception as e:
        log.error("Serving the ProcessManager received an Exception")
        log.exception(e)
    finally:
        if _cleanup_coroutines:
            for coroutine in _cleanup_coroutines:
                coroutine()

        # Release process manager resources
        log.info("Shutting down the process manager")
        try:
            pm.shutdown()
        except Exception as e:
            log.error(f"Failed to shut down the process manager: {e}")
        log.info("Process manager shut down complete")


@click.command()
@click.argument("pm-conf", type=str)
@click.argument("pm-port", type=int)
@click.option(
    "-l",
    "--log-level",
    type=click.Choice(logging_log_levels.keys(), case_sensitive=False),
    default="INFO",
    help="Set the log level",
)
@click.option(
    "-o/-no",
    "--override-logs/--no-override-logs",
    type=bool,
    default=True,
    help="Override logs, if --no-override-logs filenames have the timestamp of the run.",
)
@click.option(
    "-lp",
    "--log-path",
    type=str,
    default=None,
    help="Log path of process_manager logs.",
)
@click.option(
    "-e",
    "--execution-path",
    type=click.Path(exists=True, file_okay=False, writable=True, resolve_path=True),
    default=None,
    help=(
        "Define the working path for which the process manager will operate. Sets the "
        "current working directory for all operations."
    ),
)
def process_manager_cli(
    pm_conf: str,
    pm_port: int,
    log_level: str,
    override_logs: bool,
    log_path: str,
    execution_path: str | None,
) -> None:
    get_root_logger(log_level)
    pm_conf = get_process_manager_configuration(pm_conf)
    run_pm(
        pm_conf=pm_conf,
        pm_address=f"0.0.0.0:{pm_port}",
        log_level=log_level,
        override_logs=override_logs,
        log_path=log_path,
        running_mode=ProcessManagerRunningMode.Subprocess,
        execution_path=execution_path,
    )
