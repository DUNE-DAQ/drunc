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
@click.option(
    "--name",
    "-n",
    type=str,
    default="session_name",
    show_default=True,
    help="The name to assign to the active session.",
)
@click.pass_context
def load_session(ctx, session_file: str, session_id: str, name: str) -> None:
    """Load a session based on the provided configuration file path and ID."""
    response = ctx.obj.get_driver("session_manager").load_session(
        session_file, session_id, name=name
    )
    click.echo(response)
