"""Session Manager CLI interface for Drunc."""

import signal
from concurrent import futures

import click
import grpc
from daqpytools.logging import logging_log_levels
from druncschema.session_manager_pb2_grpc import add_SessionManagerServicer_to_server

from drunc.grpc_settings import (
    MANAGER_SERVER_GRPC_CONFIG,
    MANAGER_SERVER_GRPC_MAX_WORKERS,
)
from drunc.session_manager.configuration import SessionManagerConfHandler
from drunc.session_manager.session_manager import SessionManager
from drunc.utils.grpc_utils import RichErrorServerInterceptor
from drunc.utils.utils import get_logger, get_root_logger


def serve(session_manager: SessionManager, address: str) -> None:
    """Start the gRPC server for the session manager.

    Args:
        session_manager: The session manager instance to serve.
        address: The address to bind the server to.
    """
    logger = get_logger("session_manager.serve")
    server = None

    # Gracefully handel a sigterm and shutdown this + child RCs
    def handle_sigterm(signum, frame) -> None:
        logger.info("SIGTERM received, shutting down session manager server")
        if server is None:
            raise KeyboardInterrupt
        server.stop(1)

    previous_sigterm_handler = signal.signal(signal.SIGTERM, handle_sigterm)
    try:
        session_manager.prepare_for_serving()
        server = grpc.server(
            futures.ThreadPoolExecutor(max_workers=MANAGER_SERVER_GRPC_MAX_WORKERS),
            options=MANAGER_SERVER_GRPC_CONFIG,
            interceptors=[RichErrorServerInterceptor()],
        )
        add_SessionManagerServicer_to_server(session_manager, server)
        port = server.add_insecure_port(address)
        server.start()
        logger.info(f"{session_manager.name} listening on port {port}")
        server.wait_for_termination(timeout=None)
    finally:
        try:
            if server is not None:
                server.stop(0)
        finally:
            session_manager.shutdown()
            signal.signal(signal.SIGTERM, previous_sigterm_handler)


@click.command()
@click.argument("sm-port", type=int)
@click.option(
    "-l",
    "--log-level",
    type=click.Choice(logging_log_levels, case_sensitive=False),
    default="INFO",
    help="Set the log level (default is 'INFO').",
)
def session_manager_cli(log_level: str, sm_port: int) -> None:
    """CLI interface for the Drunc session manager.

    This command starts the session manager service, which allows clients to manage
    and interact with drunc sessions.
    """
    get_root_logger(log_level)

    app_name = "session_manager"
    logger = get_logger(app_name, rich_handler=True)

    # Load the configuration for the session manager.
    config = SessionManagerConfHandler.from_pyobject(data=None)
    logger.info(f"Using '{config}' as the SessionManager configuration.")

    # Load the session manager.
    session_manager = SessionManager("session_manager", config)
    logger.info("Creating session manager.")

    try:
        serve(session_manager, f"0.0.0.0:{sm_port}")
    except Exception as e:
        logger.error("Error whilst serving the session manager.")
        logger.exception(e)
