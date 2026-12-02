"""Exact decimals. Binary floating point never reaches the wire."""
from __future__ import annotations

from decimal import Decimal, InvalidOperation
from typing import Any, Optional, Union

from .. import ctrader_pb2 as pb

Number = Union[Decimal, int]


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
