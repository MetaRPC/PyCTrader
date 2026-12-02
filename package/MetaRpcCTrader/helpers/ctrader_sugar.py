"""Top layer: one-line trading helpers. Quantities are UNITS, not lots."""
from __future__ import annotations

import asyncio
from typing import Any, Dict, List, NamedTuple, Optional, Union

import grpc

from .. import ctrader_pb2 as pb
from .errors import ApiException, TradeOutcomeUnknown, account_closed
from .values import Number, TradeCommand, need_id, positive, to_decimal
from .ctrader_account import CTraderAccount, _cancels, _on_connection, _request_id
from .ctrader_service import _FINAL, TradeResult, CTraderService


class _All:
    def __repr__(self) -> str:
        return "ALL"


#: ``close(position_id, ALL)`` closes all of a position. ``None`` is refused: an unknown size must never mean "everything".
ALL = _All()


class CloseResult(NamedTuple):
    """What ``close_all`` did with one position.

    ``sent`` is False when nothing was sent for the position. ``command`` is the answer, ``error`` the exception; both are None when not attempted.
    """

    position_id: str
    client_request_id: str
    sent: bool
    command: Optional[TradeCommand]
    error: Optional[ApiException]


class CTraderSugar:
    """One-line trading helpers on top of :class:`CTraderService`.

    Every method belongs to the connection that was current when it was called, for all its steps. Give ``connection_id`` to use another one.
    """

    def __init__(self, service: Union[CTraderService, CTraderAccount]):
        #: The service below.
        self.service = CTraderService(service) if isinstance(service, CTraderAccount) else service

    def __repr__(self) -> str:
        return f"<{type(self).__name__} of {self.service.account!r}>"

    def __getstate__(self) -> Dict[str, str]:
        return {"account": repr(self.service.account)}  # for tools that dump objects

    def __setstate__(self, state: Any) -> None:
        raise TypeError("this object cannot be restored; make a new one")

    def _pin(self, connection_id: Optional[str]) -> str:
        return self.service._pin(connection_id)

    @property
    def id(self) -> str:
        """The current connection id of the account."""
        return self.service.id

    @_on_connection
    async def buy_market(self, symbol: str, units: Number, *, connection_id: str = "") -> TradeCommand:
        """Buys at market. The answer is often only SUBMITTED; :meth:`buy_market_and_wait` waits for the position."""
        return await self.service.order(symbol, "buy", "market", units, connection_id=connection_id)

    @_on_connection
    async def sell_market(self, symbol: str, units: Number, *, connection_id: str = "") -> TradeCommand:
        """Sells at market. The answer is often only SUBMITTED; :meth:`sell_market_and_wait` waits for the position."""
        return await self.service.order(symbol, "sell", "market", units, connection_id=connection_id)

    @_on_connection
    async def buy_market_and_wait(self, symbol: str, units: Number, timeout: float = 45.0, *, connection_id: str = "") -> TradeResult:
        """Buys at market once, waits for the result and finds the position with its real size. See ``market_order_and_wait`` of the service."""
        return await self.service.market_order_and_wait(symbol, "buy", units, timeout, connection_id=connection_id)

    @_on_connection
    async def sell_market_and_wait(self, symbol: str, units: Number, timeout: float = 45.0, *, connection_id: str = "") -> TradeResult:
        """Sells at market once, waits for the result and finds the position with its real size. See ``market_order_and_wait`` of the service."""
        return await self.service.market_order_and_wait(symbol, "sell", units, timeout, connection_id=connection_id)

    @_on_connection
    async def buy_limit(self, symbol: str, units: Number, price: Number, stop_loss: Optional[Number] = None, take_profit: Optional[Number] = None, *,
                        connection_id: str = "") -> TradeCommand:
        """Places a buy limit."""
        return await self.service.order(symbol, "buy", "limit", units, price, stop_loss, take_profit, connection_id=connection_id)

    @_on_connection
    async def sell_limit(self, symbol: str, units: Number, price: Number, stop_loss: Optional[Number] = None, take_profit: Optional[Number] = None, *,
                         connection_id: str = "") -> TradeCommand:
        """Places a sell limit."""
        return await self.service.order(symbol, "sell", "limit", units, price, stop_loss, take_profit, connection_id=connection_id)

    @_on_connection
    async def buy_stop(self, symbol: str, units: Number, price: Number, stop_loss: Optional[Number] = None, take_profit: Optional[Number] = None, *,
                       connection_id: str = "") -> TradeCommand:
        """Places a buy stop."""
        return await self.service.order(symbol, "buy", "stop", units, price, stop_loss, take_profit, connection_id=connection_id)

    @_on_connection
    async def sell_stop(self, symbol: str, units: Number, price: Number, stop_loss: Optional[Number] = None, take_profit: Optional[Number] = None, *,
                        connection_id: str = "") -> TradeCommand:
        """Places a sell stop."""
        return await self.service.order(symbol, "sell", "stop", units, price, stop_loss, take_profit, connection_id=connection_id)

    @_on_connection
    async def protect(self, position_id: str, stop_loss: Optional[Number] = None, take_profit: Optional[Number] = None, *,
                      connection_id: str = "") -> TradeCommand:
        """Sets the stop loss and/or take profit of a position. A value left out is not changed."""
        request = pb.ModifyPositionRequest(
            position_id=position_id,
            stop_loss=None if stop_loss is None else pb.ProtectionChange(value=positive(stop_loss, "stop_loss")),
            take_profit=None if take_profit is None else pb.ProtectionChange(value=positive(take_profit, "take_profit")))
        return await self.service.account.position_modify(request, connection_id=connection_id)

    @_on_connection
    async def clear_protection(self, position_id: str, stop_loss: bool = True, take_profit: bool = True, *, connection_id: str = "") -> TradeCommand:
        """Removes the stop loss and/or take profit of a position."""
        request = pb.ModifyPositionRequest(
            position_id=position_id,
            stop_loss=pb.ProtectionChange(clear=True) if stop_loss else None,
            take_profit=pb.ProtectionChange(clear=True) if take_profit else None)
        return await self.service.account.position_modify(request, connection_id=connection_id)

    @_on_connection
    async def close(self, position_id: str, units: Union[Number, _All] = ALL, *, connection_id: str = "") -> TradeCommand:
        """Closes a position, or part of it. Without ``units`` it first reads the size of the position and then closes all of it.

        ``units=None`` is refused: the ``filled`` of a result can be None ("nobody can tell"), and that must not close everything.

        COMPLETED means "processing finished": read the positions to see whether the position is really gone.
        """
        need_id(position_id, "position_id")
        if not isinstance(units, _All):
            request = pb.ClosePositionRequest(position_id=position_id, quantity=positive(units, "units"))
            return await self.service.account.position_close(request, connection_id=connection_id)
        for position in await self.service.positions(connection_id=connection_id):
            if position.id == position_id:
                return await self._close_whole(position, "", connection_id)
        raise ApiException("POSITION_NOT_FOUND", "POSITION_NOT_FOUND: " + position_id, grpc.StatusCode.NOT_FOUND)

    @_on_connection
    async def close_all(self, symbol: Optional[str] = None, *, connection_id: str = "") -> List[CloseResult]:
        """Closes every open position (of one symbol when given), one after another, and returns one result per position.

        A refused close does not stop the others. After an unknown outcome nothing more is sent: the remaining results have ``sent`` False.
        Nothing raised by a close is lost: look at ``command`` and ``error`` of every result.
        When you stop the task (Ctrl+C, a time limit, ``task.cancel()``) and the result of any close is not known, :class:`TradeOutcomeUnknown` is raised instead,
        with the results so far in ``results``. A plain ``CancelledError`` means: every close that was sent has a final answer.
        """
        results: List[CloseResult] = []
        before = _cancels()  # a task that was stopped earlier may still close positions while it cleans up
        stopped = False
        stop: Optional[BaseException] = None
        for position in await self.service.positions(symbol, connection_id=connection_id):
            request_id = _request_id("")
            if not stopped and _cancels() > before:  # Ctrl+C while this code runs
                stopped, stop = True, asyncio.CancelledError("this task was asked to stop")
            if stopped:
                results.append(CloseResult(position.id, request_id, False, None, None))
                continue
            try:
                command = await self._close_whole(position, request_id, connection_id)
                results.append(CloseResult(position.id, request_id, True, command, None))
                stopped = command.state == pb.EXECUTION_UNKNOWN
            except ApiException as error:
                results.append(CloseResult(position.id, request_id, error.code not in ("POSITION_QUANTITY_UNAVAILABLE", "ACCOUNT_CLOSED"), None, error))
                stopped = isinstance(error, TradeOutcomeUnknown) or error.code == "ACCOUNT_CLOSED"
                if error.code == "ACCOUNT_CLOSED" or isinstance(error, TradeOutcomeUnknown) and error.stopped:
                    stop = error
            except asyncio.CancelledError as error:  # before it was sent
                results.append(CloseResult(position.id, request_id, False, None, None))
                stopped, stop = True, error
            except Exception as error:  # whatever it is, the earlier results must not be lost
                failure = ApiException("INTERNAL", f"{type(error).__name__}: {error}", grpc.StatusCode.INTERNAL, client_request_id=request_id)
                results.append(CloseResult(position.id, request_id, False, None, failure))
                stopped = True
        unclear = [r for r in results if r.sent and (r.command.state not in _FINAL if r.command is not None else isinstance(r.error, TradeOutcomeUnknown))]
        if stop is None and unclear and (_cancels() > before or self.service.account._closed):
            stop = asyncio.CancelledError("this task was asked to stop") if _cancels() > before else account_closed()
        if stop is None:
            return results
        if unclear and not isinstance(stop, TradeOutcomeUnknown):
            stop = TradeOutcomeUnknown("PositionClose", unclear[-1].client_request_id, str(connection_id), grpc.StatusCode.CANCELLED, stop)
        if isinstance(stop, TradeOutcomeUnknown):
            stop.results = results
        elif isinstance(stop, ApiException) and any(r.sent for r in results):
            return results  # the account object was closed; every close that was sent has a final answer
        raise stop

    async def _close_whole(self, position: pb.Position, request_id: str, connection_id: str) -> TradeCommand:
        size = to_decimal(position.quantity)
        if size is None or size <= 0:
            raise ApiException("POSITION_QUANTITY_UNAVAILABLE", "POSITION_QUANTITY_UNAVAILABLE: " + position.id, grpc.StatusCode.FAILED_PRECONDITION,
                               client_request_id=request_id)
        request = pb.ClosePositionRequest(client_request_id=request_id, position_id=position.id, quantity=position.quantity)
        return await self.service.account.position_close(request, connection_id=connection_id)
