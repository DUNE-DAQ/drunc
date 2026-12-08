import click
from druncschema.common_pb2 import LoggerTarget

from drunc.utils.utils import get_logger, log_echo


@click.command("echo")
@click.argument("text", required=True)
@click.option(
    "--server/--local",
    default=False,
    help="Send the message to the server via RPC (default: log locally only).",
)
@click.option(
    "--logger",
    type=click.Choice(["echo", "main"]),
    default="echo",
    callback=lambda context, parameter, value: LoggerTarget.Value(value.upper()),
    help="Which logger to target when logging on the server.",
)
@click.option(
    "-s",
    "--severity",
    type=str,
    default="INFO",
    help="Severity level of the log message (default INFO).",
)
@click.pass_context
def echo(ctx, text: str, server: bool, logger: int, severity: str) -> None:
    """Log a message locally or send it to the session manager server."""
    if not server:
        target_log = (
            log_echo
            if logger == LoggerTarget.ECHO
            else get_logger("session_manager.echo")
        )
        getattr(target_log, severity.lower(), target_log.info)(text)
        return

    ctx.obj.get_driver("session_manager").send_log(
        text=text,
        severity=severity,
        logger=logger,
    )


from rich.panel import Panel


@click.command("describe")
@click.pass_context
def describe(ctx) -> None:
    """List the methods exposed by this endpoint."""
    response = ctx.obj.get_driver("session_manager").describe()
    click.echo(response)


@click.command("list_all_sessions")
@click.pass_context
def list_all_sessions(ctx) -> None:
    """List all active sessions."""
    response = ctx.obj.get_driver("session_manager").list_all_sessions()
    click.echo(response)


@click.command("list_all_configs")
@click.pass_context
def list_all_configs(ctx) -> None:
    """List all available configurations."""
    response = ctx.obj.get_driver("session_manager").list_all_configs()
    click.echo(response)


@click.command("load_session")
@click.option(
    "--session-file",
    "-f",
    type=str,
    required=True,
    help="The file containing the session to load.",
)
@click.option(
    "--session-id",
    "-i",
    type=str,
    required=True,
    help="The ID of the session to load.",
)
@click.pass_context
def load_session(ctx, session_file: str, session_id: str) -> None:
    """Load a session based on the provided configuration file path and ID."""
    response = ctx.obj.get_driver("session_manager").load_session(
        session_file, session_id
    )
    click.echo(response)


@click.command("boot_run_control")
@click.argument("session_id", type=str)
@click.pass_context
def boot_run_control(ctx, session_id: str) -> None:
    driver = ctx.obj.get_driver("session_manager")
    driver.boot_run_control(session_id)
    sessions = driver.list_all_sessions().active_sessions
    session = next(
        (
            session
            for session in sessions
            if session.config_key.session_id == session_id
        ),
        None,
    )
    if session is None or not session.HasField("run_control_address"):
        raise click.ClickException(
            f"Run control address for session '{session_id}' is unavailable."
        )

    ctx.obj.print(
        Panel(
            f"Controller endpoint: '{session.run_control_address}' for session ID '{session_id}', point your 'drunc-run-control-shell' to it.",
            padding=(2, 6),
            style="violet",
            border_style="violet",
        ),
        justify="center",
    )  # rich tables require console printing


@click.command("terminate_run_control")
@click.argument("session_id", type=str)
@click.pass_context
def terminate_run_control(ctx, session_id: str) -> None:
    response = ctx.obj.get_driver("session_manager").terminate_run_control(session_id)
    click.echo(response)
