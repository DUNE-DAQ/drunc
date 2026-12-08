"""gRPC utilities for DRUNC."""

from __future__ import annotations

import traceback
from dataclasses import dataclass
from typing import Callable, NoReturn, TypeVar, cast

import grpc
from druncschema.generic_pb2 import PlainText
from druncschema.request_response_pb2 import Response, ResponseFlag
from druncschema.token_pb2 import Token
from google.protobuf import any_pb2, json_format
from google.protobuf.descriptor import FieldDescriptor
from google.protobuf.message import Message
from google.rpc import code_pb2, error_details_pb2, status_pb2
from grpc_status import rpc_status

from drunc.exceptions import (
    DruncCommandException,
    DruncException,
)
from drunc.utils.utils import get_logger


class UnpackingError(DruncCommandException):
    """Exception raised when unpacking gRPC messages fails."""

    def __init__(self, data: object, format: type[Message]) -> None:
        """Initialize the UnpackingError.

        Args:
            data: The data that failed to unpack.
            format: The expected format.
        """
        self.data = data
        self.format = format

        super().__init__(
            f"Cannot unpack '{data}' to '{format.DESCRIPTOR.name}'",
            code_pb2.INVALID_ARGUMENT,
        )


def unpack_error_response(name: str, text: str, token: Token) -> Response:
    """Create a response for unpacking errors.

    Args:
        name: The name of the command or service.
        text: The error message to include in the response.
        token: The token associated with the request.

    Returns:
        response: the response object containing the error message.
    """
    return Response(
        name=name,
        token=token,
        data=pack_to_any(PlainText(text=text)),
        flag=ResponseFlag.NOT_EXECUTED_BAD_REQUEST_FORMAT,
        children=[],
    )


def pack_to_any(data: Message) -> any_pb2.Any:
    """Pack a protobuf message into an Any message.

    Args:
        data: The protobuf message to pack.

    Returns:
        any_pb2.Any: The packed message.
    """
    any = any_pb2.Any()
    any.Pack(data)
    return any


T = TypeVar("T", bound=Message)


def unpack_any(data: any_pb2.Any, format: type[T]) -> T:
    """Unpack an Any message into a specific protobuf format.

    Args:
        data: The Any message to unpack.
        format: The protobuf message type to unpack into.

    Returns:
        Message: The unpacked message.

    Raises:
        UnpackingError: If the message cannot be unpacked into the specified format.
    """
    req = format()
    if not data.Is(req.DESCRIPTOR):
        raise UnpackingError(data, type(req))
    data.Unpack(req)
    return req


class ServerUnreachable(DruncException):
    """Exception raised when the gRPC server is unreachable."""

    def __init__(self, message: str) -> None:
        """Initialize the ServerUnreachable exception.

        Args:
            message: The error message.
        """
        self.message = message
        super(ServerUnreachable, self).__init__(message)


class ServerTimeout(DruncException):
    grpc_error_code = code_pb2.DEADLINE_EXCEEDED

    """Exception raised when the gRPC server times out."""

    def __init__(self, message: str) -> None:
        """Initialize the ServerTimeout exception.

        Args:
            message: The error message.
        """
        self.message = message
        super(ServerTimeout, self).__init__(message)


def server_is_reachable(grpc_error: grpc.RpcError) -> bool:
    """
    Check if server is reachable.

    Args:
        grpc_error (grpc.RpcError): The gRPC error

    Returns:
        bool: True if the server is reachable, False if the error indicates it is unavailable
    """
    if hasattr(grpc_error, "_state"):
        if grpc_error._state.code == grpc.StatusCode.UNAVAILABLE:
            return False

    elif hasattr(grpc_error, "_code"):
        if grpc_error._code == grpc.StatusCode.UNAVAILABLE:
            return False

    return True


def rethrow_if_unreachable_server(grpc_error: grpc.RpcError) -> None:
    """
    Raise a ServerUnreachable exception if the gRPC error indicates the server is unreachable.

    Args:
        grpc_error (grpc.RpcError): The gRPC error

    Raises:
        ServerUnreachable: If the error indicates the server is unavailable
    """
    if not server_is_reachable(grpc_error):
        if hasattr(grpc_error, "_state"):
            raise ServerUnreachable(grpc_error._state.details) from grpc_error
        elif hasattr(grpc_error, "_details"):
            raise ServerUnreachable(grpc_error._details) from grpc_error


def rethrow_if_timeout(grpc_error: grpc.RpcError) -> None:
    """
    Raise a ServerTimeout if timeout.

    Args:
        grpc_error (grpc.RpcError): The gRPC error

    Raises:
        ServerTimeout: If the error code is DEADLINE_EXCEEDED
    """
    if hasattr(grpc_error, "_state"):
        if grpc_error._state.code == grpc.StatusCode.DEADLINE_EXCEEDED:
            raise ServerTimeout(grpc_error._state.details) from grpc_error


def handle_grpc_error(error: grpc.RpcError) -> NoReturn:
    """
    Handle gRPC errors by rethrowing them with appropriate context.

    Args:
        error: The gRPC error to handle.

    Raises:
        A custom exception if the error matches a known category, or the original
        gRPC error if no classification applies.
    """
    rethrow_if_unreachable_server(error)
    rethrow_if_timeout(error)
    raise error


def interrupt_if_unreachable_server(grpc_error: grpc.RpcError) -> str | None:
    """Interrupt if server is not reachable and return the error details.

    Args:
        grpc_error: The gRPC error

    Returns:
        str | None: The internal error details if the server is unreachable and details are available;
                    otherwise, returns None.
    """
    if not server_is_reachable(grpc_error):
        if hasattr(grpc_error, "_state"):
            return str(grpc_error._state.details)
        elif hasattr(grpc_error, "_details"):
            return str(grpc_error._details)
    return None


def copy_token(token: Token) -> Token:
    """Create a copy of the original token.

    Args:
        token: The original token to copy.

    Returns:
        A copy of the original token.
    """
    token_copy = Token()
    token_copy.CopyFrom(token)
    return token_copy


def dict_to_grpc_proto(
    data: dict[str, object], proto_class_instance: Message
) -> Message:
    """Converts a Python dictionary into an instance of a gRPC Protobuf message.

    'proto_class_instance' should be an empty instance, e.g., Token()

    Args:
        data: The dictionary to convert.
        proto_class_instance: An empty instance of the target protobuf message type.

    Returns:
        Message: The converted protobuf message.
    """
    return json_format.ParseDict(data, proto_class_instance, ignore_unknown_fields=True)


# -----------------------------------------------------
#    GRPC Rich Error Utils
# -----------------------------------------------------


@dataclass
class GrpcErrorDetails:
    """
    A structured representation of a gRPC error, including its status code,
    message, and any extracted rich error details. Used to extract and format
    detailed error information on the client side.

    Attributes:
        code (str): The gRPC status code name (e.g., "NOT_FOUND")
        message (str): The error message from the gRPC status
        details: A list of formatted error detail strings or protobuf Messages.
    """

    code: str
    message: str
    details: list[str | Message]

    def __str__(self) -> str:
        """Return a human-readable string representation of the error."""
        lines = [f"[{self.code}] {self.message}"]
        for detail in self.details:
            # If it's a Proto message format the error detail
            if isinstance(detail, Message):
                lines.extend(format_error_details(detail))
            else:
                lines.append(str(detail))
        return "\n".join(lines)


def format_error_details(detail: Message) -> list[str]:
    """
    Format protobuf message fields into human-readable strings.

    Args:
        detail (Message): A protobuf message representing a gRPC error detail

    Returns:
        list[str]: A list of formatted strings describing the message's fields and values.
                    Format: "field_name: value" for simple messages
                    or "field_name: field1=value1, field2=value2" for nested messages
    """

    results = []

    # if detail is not a valid Protobuf message
    if not hasattr(detail, "DESCRIPTOR"):
        return [str(detail)]

    for field in detail.DESCRIPTOR.fields:
        value = getattr(detail, field.name)

        # Skip empty values
        if not value and value != 0 and value is not False:
            continue

        # Handle nested messages
        if field.type == FieldDescriptor.TYPE_MESSAGE:
            if field.is_repeated:
                # Handle repeated nested messages
                for item in value:
                    parts = _extract_message_parts(item)
                    if parts:
                        results.append(f"{field.name}: {', '.join(parts)}")
            else:
                # Handle single nested message
                parts = _extract_message_parts(value)
                if parts:
                    results.append(f"{field.name}: {', '.join(parts)}")
        else:
            # Handle simple fields
            results.append(f"{field.name}: {value}")

    return results if results else [str(detail)]


def _extract_message_parts(message: Message) -> list[str]:
    """
    Extract field=value pairs from a message.

    Args:
        message (Message): A protobuf message instance to extract fields from

    Returns:
        list[str]: A list of strings representing non-empty field=value pairs
    """
    if not hasattr(message, "DESCRIPTOR"):
        return [str(message)] if message else []
    parts = []
    for field in message.DESCRIPTOR.fields:
        value = getattr(message, field.name)
        if value not in (None, "", [], {}) and value != 0 and value is not False:
            parts.append(f"{field.name}={value}")
    return parts


# All known Google error detail types.
# More info here https://github.com/googleapis/googleapis/blob/master/google/rpc/error_details.proto
_ERROR_DETAIL_TYPES = (
    error_details_pb2.BadRequest,
    error_details_pb2.QuotaFailure,
    error_details_pb2.RetryInfo,
    error_details_pb2.PreconditionFailure,
    error_details_pb2.ErrorInfo,
    error_details_pb2.Help,
    error_details_pb2.DebugInfo,
    error_details_pb2.LocalizedMessage,
    error_details_pb2.ResourceInfo,
    error_details_pb2.RequestInfo,
)


def extract_grpc_rich_error(grpc_error: grpc.RpcError) -> GrpcErrorDetails:
    """
    Extract rich error details from a gRPC error using Google's error model.

    Args:
        grpc_error: The gRPC error to parse

    Returns:
        GrpcErrorDetails with structured error information
    """
    code = grpc_error.code().name if grpc_error.code() else "UNKNOWN"
    message = grpc_error.details() or "No message"

    try:
        status = rpc_status.from_call(cast(grpc.Call, grpc_error))
    except NotImplementedError:
        return GrpcErrorDetails(code=code, message=message, details=[])

    # Fallback to simple error if no rich status
    if status is None:
        return GrpcErrorDetails(code=code, message=message, details=[])

    # Extract all error details
    error_details = []
    for any_detail in status.details:
        detail_extracted = False
        for detail_type in _ERROR_DETAIL_TYPES:
            if any_detail.Is(detail_type.DESCRIPTOR):
                msg = detail_type()
                any_detail.Unpack(msg)
                error_details.append(msg)
                detail_extracted = True
                break

        if not detail_extracted:
            error_details.append(f"Unknown detail type: {any_detail.type_url}")

    return GrpcErrorDetails(
        code=code, message=status.message or "No message", details=error_details
    )


def abort_with_rich_details(
    context: grpc.ServicerContext,
    grpc_error_code: int,
    message: str,
    error_objs: list[Message],
) -> NoReturn:
    """
    Pack a list of detail objects into a single gRPC Status.

    Args:
        context (grpc.ServicerContext): The gRPC context used to abort the RPC
        grpc_error_code (code_pb2.Code): A gRPC status code from `google.rpc.code_pb2`
            (e.g., `code_pb2.INTERNAL`, `code_pb2.INVALID_ARGUMENT`)
        message (str): Quick description of the error
        error_objs (list): A list of protobuf messages providing additional structured
            error details. It will be packed into a google.protobuf.Any
    Raises:
        grpc.RpcError: Terminate the RPC with the constructed error status"""
    any_details: list[any_pb2.Any] = []

    for obj in error_objs:
        detail_any = any_pb2.Any()
        detail_any.Pack(obj)
        any_details.append(detail_any)

    rich_status = status_pb2.Status(
        code=grpc_error_code,
        message=message,
        details=any_details,
    )

    context.abort_with_status(rpc_status.to_status(rich_status))
    raise Exception(f"Aborting with status: {message}")


class RichErrorServerInterceptor(grpc.ServerInterceptor):
    """
    A gRPC server interceptor that catches exceptions and converts them into
    rich error statuses with structured error details. A non-OK status already
    set by a handler is left to gRPC.
    """

    def intercept_service(  # type: ignore[override]
        self,
        continuation: Callable[
            [grpc.HandlerCallDetails],
            grpc.RpcMethodHandler[object, object] | None,
        ],
        handler_call_details: grpc.HandlerCallDetails,
    ) -> grpc.RpcMethodHandler[object, object] | None:
        """
        Intercept gRPC service calls to handle exceptions and convert them
        into rich error statuses.
        """
        handler = continuation(handler_call_details)
        if handler is None:
            return None

        def error_wrapper(request: object, context: grpc.ServicerContext) -> object:
            try:
                unary_unary = handler.unary_unary
                if unary_unary is None:
                    return handler
                return unary_unary(request, context)

            except DruncException as e:
                abort_with_rich_details(
                    context, int(e.grpc_error_code), str(e), e.rich_details
                )
            except Exception as error:
                # Don't replace an existing non-OK status
                code = context.code()
                if code is not None and code != grpc.StatusCode.OK:
                    raise

                trace_logger = get_logger("grpc.unexpected_errors", rich_handler=False)
                trace_logger.error(
                    "Unexpected exception in gRPC handler:\n%s",
                    traceback.format_exc(),
                )
                details = [
                    error_details_pb2.ErrorInfo(
                        reason="UNEXPECTED_SERVER_ERROR",
                        domain="drunc",
                    ),
                ]
                abort_with_rich_details(
                    context,
                    code_pb2.INTERNAL,
                    str(error),
                    details,
                )

        if handler.unary_unary:
            # only wrap unary-unary calls
            return grpc.unary_unary_rpc_method_handler(
                error_wrapper,
                request_deserializer=handler.request_deserializer,
                response_serializer=handler.response_serializer,
            )
        return handler


class _GRPCCallWrapper:
    """Wraps the gRPC Call/Future object to catch exceptions.
    This is because the gRPC errors happen when the response is read, not when the
    request is made. So we need to wrap the Future object and catch the exception when the result is read."""

    def __init__(self, call, method, logger):
        self._call = call
        self._method = method
        self._logger = logger

    def _handle_error(self, exception):
        if isinstance(exception, grpc.RpcError):
            try:
                error_details = extract_grpc_rich_error(exception)
                self._logger.error(error_details)
            except Exception as extraction_error:
                self._logger.debug(
                    f"Could not extract rich error details: {extraction_error}",
                    exc_info=True,
                )
            handle_grpc_error(exception)

    def __getattr__(self, attr):
        # intercept the .result() call and process the error
        # to be used in tests if a mock passes an exception directly
        # to do: make mocks pass a Future
        if attr == "result" and isinstance(self._call, Exception):

            def handle_mocked_error(*args, **kwargs):
                self._handle_error(self._call)
                raise self._call

            return handle_mocked_error

        # Wrap the Future's methods to catch the error when it resolves.
        val = getattr(self._call, attr)
        if attr in ("result", "exception"):

            def wrapper(*args, **kwargs):
                try:
                    res = val(*args, **kwargs)
                    if attr == "exception" and res is not None:
                        self._handle_error(res)
                    return res
                except Exception as e:
                    self._handle_error(e)
                    raise

            return wrapper
        return val


class RichErrorClientInterceptor(grpc.UnaryUnaryClientInterceptor):
    def __init__(self, logger):
        self.log = logger

    def intercept_unary_unary(self, continuation, client_call_details, request):
        response_call = continuation(
            client_call_details, request
        )  # continue the RPC call on the underlying channel
        return _GRPCCallWrapper(response_call, client_call_details.method, self.log)
