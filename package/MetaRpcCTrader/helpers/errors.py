"""Errors raised by the CTrader SDK."""
from __future__ import annotations

import re
from typing import Optional

import grpc

_REASON = re.compile(r"([A-Z0-9_]{3,})(?::.*)?", re.S)

# After these statuses nobody can tell whether a trade was executed.
_UNKNOWN_OUTCOME = frozenset({
    grpc.StatusCode.UNAVAILABLE,
    grpc.StatusCode.DEADLINE_EXCEEDED,
    grpc.StatusCode.UNKNOWN,
    grpc.StatusCode.INTERNAL,
    grpc.StatusCode.CANCELLED,
})
# The gRPC library itself also makes up these, for example from a stream reset, an HTTP 401/403/404 page of a proxy, or an answer that is too large.
# It never makes up the remaining ones (INVALID_ARGUMENT, NOT_FOUND, FAILED_PRECONDITION and so on): those come from the server.
_MADE_UP_TOO = frozenset({
    grpc.StatusCode.RESOURCE_EXHAUSTED,
    grpc.StatusCode.PERMISSION_DENIED,
    grpc.StatusCode.UNAUTHENTICATED,
    grpc.StatusCode.UNIMPLEMENTED,
})
# Refusals the service sends with one of those statuses and without a reason token.
_SERVICE_REFUSALS = frozenset({"API key does not allow trading.", "Grant has been revoked.", "Unknown command."})
# Streams subscribe again after these reasons, whatever the status.
_STREAM_REASONS = frozenset({"RATE_LIMITED", "AUTHORITY_BUSY", "ACCOUNT_RESYNCHRONIZATION_REQUIRED", "TRADE_HISTORY_OVERFLOW_RESYNCHRONIZE"})


class ApiException(Exception):
    """The service refused the call, or the call failed.

    ``code``: a stable reason such as ``TERMINAL_INSTANCE_NOT_FOUND``, or the name of the gRPC status when there is no reason.
    ``client_request_id``: the id of the trade, on every exception of a trading call.
    ``connection_id``: the connection the call was made on. Keep it private.
    """

    def __init__(self, code: str, message: str, status_code: grpc.StatusCode, *, client_request_id: str = "", connection_id: str = "",
                 http_status: int = 0):
        super().__init__(message or code)
        self.code = code
        self.message = message
        self.status_code = status_code
        self.client_request_id = client_request_id
        self.connection_id = connection_id
        #: The HTTP status, for the browser sign-in calls only.
        self.http_status = http_status

    @classmethod
    def from_rpc(cls, error: grpc.aio.AioRpcError, client_request_id: str = "", connection_id: str = "") -> "ApiException":
        """Turns a gRPC error into an ApiException."""
        detail = error.details() or ""
        return cls(reason_of(detail) or error.code().name, detail, error.code(), client_request_id=client_request_id, connection_id=connection_id)


class TradeOutcomeUnknown(ApiException):
    """A trading call lost its answer. The trade may or may not have happened. It was NOT sent again.

    Ask ``resolve_outcome`` of the service layer, and check the open positions, before doing anything else.
    """

    OUTCOME_UNKNOWN = "TRADE_OUTCOME_UNKNOWN"

    def __init__(self, operation: str, client_request_id: str, connection_id: str, status_code: grpc.StatusCode, cause: Optional[BaseException] = None):
        super().__init__(
            self.OUTCOME_UNKNOWN,
            f"{self.OUTCOME_UNKNOWN}: {operation} {client_request_id} lost its answer ({status_code.name}); "
            "it may or may not have been executed and was not sent again. Check your open positions and orders.",
            status_code, client_request_id=client_request_id, connection_id=connection_id)
        self.operation = operation
        self.cause = cause


def reason_of(detail: str) -> Optional[str]:
    """The reason of a detail that is ``REASON`` or ``REASON: text``, or None."""
    found = _REASON.fullmatch(detail or "")
    return found.group(1) if found else None


def is_refusal(error: grpc.aio.AioRpcError) -> bool:
    """True only when the server itself surely refused the request. In every other case the request may have been carried out."""
    if error.code() in _UNKNOWN_OUTCOME:
        return False
    if error.code() not in _MADE_UP_TOO:
        return True
    detail = error.details() or ""
    return reason_of(detail) is not None or detail in _SERVICE_REFUSALS


def stream_may_continue(error: grpc.aio.AioRpcError) -> bool:
    """True when a stream should subscribe again after this error."""
    reason = reason_of(error.details() or "")
    if error.code() in (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.RESOURCE_EXHAUSTED) or reason in _STREAM_REASONS:
        return True
    return reason is None and error.code() in (grpc.StatusCode.INTERNAL, grpc.StatusCode.UNKNOWN, grpc.StatusCode.CANCELLED)
