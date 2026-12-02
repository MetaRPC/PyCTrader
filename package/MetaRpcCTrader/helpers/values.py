"""Exact decimals, checked options and the answer of a trading call. Binary floating point never reaches the wire."""
from __future__ import annotations

import math
from decimal import Decimal, InvalidOperation
from typing import TYPE_CHECKING, Any, Optional, Union

from .. import ctrader_pb2 as pb

Number = Union[Decimal, int]

if TYPE_CHECKING:
    class TradeCommand(pb.Command):
        message: pb.Command
        connection_id: str
        order_type: str

        def __init__(self, message: pb.Command, connection_id: str, order_type: str = "") -> None: ...
else:
    class TradeCommand:
        """The answer of a trading call. It has every field of the ``Command`` message, and it knows the connection it belongs to.

        ``message``: the plain ``Command`` message. ``connection_id``: keep it private.
        """

        __slots__ = ("message", "connection_id", "order_type")

        def __init__(self, message, connection_id, order_type=""):
            self.message, self.connection_id, self.order_type = message, str(connection_id), order_type

        def __getattr__(self, name):
            if name in TradeCommand.__slots__:
                raise AttributeError(name)
            return getattr(self.message, name)

        def __eq__(self, other):
            if isinstance(other, TradeCommand):
                return (self.message, self.connection_id) == (other.message, other.connection_id)
            return NotImplemented

        __hash__ = None

        def __repr__(self):
            m = self.message
            return f"<TradeCommand {m.operation} {pb.CommandState.Name(m.state)} request {m.client_request_id}>"

        def __reduce__(self):
            return TradeCommand, (self.message, self.connection_id, self.order_type)


def dec(value: Number) -> pb.DecimalValue:
    """Exact decimal text for a request. Takes ``Decimal`` or ``int``; a ``float`` is refused."""
    if isinstance(value, bool) or not isinstance(value, (Decimal, int)):
        raise TypeError("use decimal.Decimal or int, not " + type(value).__name__)
    number = Decimal(value)
    if not number.is_finite():
        raise ValueError("the value must be a finite number")
    text = format(number, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return pb.DecimalValue(value="0" if text in ("-0", "") else text)


def to_decimal(value: Optional[pb.DecimalValue]) -> Optional[Decimal]:
    """The decimal of a reply, or None when the provider did not send it. None never means zero."""
    if value is None or not value.value:
        return None
    try:
        number = Decimal(value.value)
    except InvalidOperation:
        raise ValueError("not a decimal: " + repr(value.value)) from None
    if not number.is_finite():
        raise ValueError("not a decimal: " + repr(value.value))
    return number


def need_id(value: str, name: str) -> None:
    """Refuses an empty id."""
    if not isinstance(value, str) or not value.strip():
        raise ValueError(name + " is empty")


def need_positive(message: Any, *names: str, required: bool = False) -> None:
    """Refuses a decimal field that is not above zero, or that is missing although it is required."""
    for name in names:
        given = message.HasField(name)
        number = to_decimal(getattr(message, name)) if given else None
        if number is None and (given or required):
            raise ValueError(name + " is required")
        if number is not None and number <= 0:
            raise ValueError(name + " must be more than zero")


def positive(value: Number, name: str) -> pb.DecimalValue:
    """Like dec, and refuses zero and less."""
    wire = dec(value)
    if value <= 0:
        raise ValueError(name + " must be more than zero")
    return wire


def seconds(value: Any, name: str, *, zero: bool = False) -> float:
    """Refuses a time limit that is not a number of seconds above zero (or zero, where allowed) and at most one day."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(name + " must be a number of seconds")
    if not math.isfinite(value) or value < 0 or value > 86_400 or (value == 0 and not zero):
        raise ValueError(f"{name} must be {'from' if zero else 'more than'} 0 {'to' if zero else 'and at most'} 86400 seconds")
    return float(value)
