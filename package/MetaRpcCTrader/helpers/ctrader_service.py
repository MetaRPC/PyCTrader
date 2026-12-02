"""Middle layer: plain decimals and symbol names instead of raw messages."""
from __future__ import annotations

import asyncio
import time
from collections import OrderedDict
from decimal import Decimal
from typing import Any, Coroutine, Dict, List, NamedTuple, Optional, Tuple, Union

import grpc

from .. import ctrader_pb2 as pb
from .errors import ApiException, TradeOutcomeUnknown
from .values import Number, TradeCommand, need_id, positive, seconds, to_decimal
from .ctrader_account import CTraderAccount, _cancels, _on_connection, _request_id

_FINAL = (pb.COMPLETED, pb.REJECTED, pb.EXPIRED_BEFORE_DISPATCH)
_KEEP_ASKING = (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED, grpc.StatusCode.INTERNAL, grpc.StatusCode.UNKNOWN, grpc.StatusCode.CANCELLED,
                grpc.StatusCode.RESOURCE_EXHAUSTED)
_NO_RECORD = "Command not found."
_KEPT_LISTS = 8
_Before = Tuple[str, Optional[Decimal]]  # side and size of a position before the order


class BidAsk(NamedTuple):
    """Two prices. None means "not available"."""

    bid: Optional[Decimal]
    ask: Optional[Decimal]


class TradeResult(NamedTuple):
    """What became of a market order.

    ``command``: the last known state. COMPLETED means "processing finished", not "fully filled".
    ``position``: the position the order opened or changed, or None when none was found.
    ``filled``: how many units the order really added to that position, or None when nobody can tell.
    ``is_new``: True when the order opened the position, False when the position existed before (an account that nets positions).
    ``candidates``: when the broker named no position, the positions of the symbol that are new or different now. One of them may be this order's, or none:
    another program can trade at the same time.
    ``older_changed``: a position that was there before is gone or smaller. Nobody can tell whether this order did it.
    """

    command: TradeCommand
    position: Optional[pb.Position]
    filled: Optional[Decimal]
    is_new: Optional[bool]
    candidates: List[pb.Position] = []
    older_changed: bool = False


class _Symbols:
    def __init__(self, instruments: List[pb.Instrument]):
        self.names: Dict[str, List[pb.Instrument]] = {}
        self.folded: Dict[str, List[pb.Instrument]] = {}
        self.ids: Dict[str, pb.Instrument] = {}
        for i in instruments:
            self.names.setdefault(i.name, []).append(i)
            self.folded.setdefault(i.name.casefold(), []).append(i)
            self.ids[i.id] = i

    def find(self, name_or_id: str) -> Optional[pb.Instrument]:
        for found in (self.names.get(name_or_id), self.folded.get(name_or_id.casefold())):
            if found:
                if len(found) > 1:
                    raise ApiException("SYMBOL_AMBIGUOUS", f"SYMBOL_AMBIGUOUS: {name_or_id} is the name of the ids {', '.join(i.id for i in found)}",
                                       grpc.StatusCode.FAILED_PRECONDITION)
                return found[0]
        return self.ids.get(name_or_id)


class CTraderService:
    """Plain values on top of :class:`CTraderAccount`.

    Every method belongs to the connection that was current when it was called, for all its steps. Give ``connection_id`` to use another one.
    """

    __slots__ = ("account", "_symbols", "__dict__", "__weakref__")  # not in vars(): the lists are kept under connection ids

    def __init__(self, account: CTraderAccount):
        if account is None:
            raise ValueError("account is required")
        #: The low-level account.
        self.account = account
        self._symbols: "OrderedDict[Tuple[str, int], _Symbols]" = OrderedDict()

    def __repr__(self) -> str:
        return f"<{type(self).__name__} of {self.account!r}>"

    def __getstate__(self) -> Dict[str, str]:
        return {"account": repr(self.account)}  # for tools that dump objects

    def __setstate__(self, state: Any) -> None:
        raise TypeError("this object cannot be restored; make a new one")

    def _pin(self, connection_id: Optional[str]) -> str:
        return self.account._pin(connection_id)

    @property
    def id(self) -> str:
        """The current connection id of the account."""
        return self.account.id

    @_on_connection
    async def balance(self, *, connection_id: str = "") -> Optional[Decimal]:
        """Account balance, or None when not available."""
        return to_decimal((await self.account.account_summary(connection_id=connection_id)).balance)

    @_on_connection
    async def equity(self, *, connection_id: str = "") -> Optional[Decimal]:
        """Account equity, or None when not available."""
        return to_decimal((await self.account.account_summary(connection_id=connection_id)).equity)

    @_on_connection
    async def symbol(self, name_or_id: str, *, connection_id: Any = "") -> pb.Instrument:
        """Finds an instrument by name (for example EURUSD) or id.

        An exact name wins, then a name that differs only in upper and lower case, then an id. Two instruments that fit equally well give
        ``SYMBOL_AMBIGUOUS``. The list is read once after every connect and kept; when something is not in it, it is read once more.
        """
        need_id(name_or_id, "symbol")
        kept = self._symbols.get((connection_id, connection_id.lists))
        found = kept.find(name_or_id) if kept else None
        if found is None:
            found = (await self._read_symbols(connection_id)).find(name_or_id)
        if found is None:
            raise ApiException("SYMBOL_NOT_FOUND", "SYMBOL_NOT_FOUND: " + name_or_id, grpc.StatusCode.NOT_FOUND)
        return found

    async def _read_symbols(self, connection_id: Any) -> _Symbols:
        instruments = list((await self.account.symbols(connection_id=connection_id)).instruments)
        symbols = _Symbols(instruments)
        if instruments:
            self._symbols[(connection_id, connection_id.lists)] = symbols
            while len(self._symbols) > _KEPT_LISTS:
                self._symbols.popitem(last=False)
        return symbols

    @_on_connection
    async def quote(self, symbol: str, *, connection_id: str = "") -> BidAsk:
        """Bid and ask of a symbol."""
        instrument = await self.symbol(symbol, connection_id=connection_id)
        q = await self.account.quote(instrument.id, connection_id=connection_id)
        return BidAsk(to_decimal(q.bid), to_decimal(q.ask))

    @_on_connection
    async def history(self, from_ms: int, to_ms: int, limit: int = 1000, *, connection_id: str = "") -> pb.HistoryReply:
        """Deals in a time range of at most 31 days. ``limit``: 1 to 1000. Check ``has_more`` and ``coverage``."""
        return await self.account.history(pb.HistoryRequest(from_ms=from_ms, to_ms=to_ms, limit=limit), connection_id=connection_id)

    @_on_connection
    async def bars(self, symbol: str, period: str, from_ms: int, to_ms: int, limit: int = 1000, *, connection_id: str = "") -> pb.BarsReply:
        """Price bars in a time range of at most 31 days. ``limit``: 1 to 1000. Check ``has_more``."""
        instrument = await self.symbol(symbol, connection_id=connection_id)
        request = pb.BarsRequest(symbol_id=instrument.id, period=period, from_ms=from_ms, to_ms=to_ms, limit=limit)
        return await self.account.bars(request, connection_id=connection_id)

    @_on_connection
    async def positions(self, symbol: Optional[str] = None, *, connection_id: str = "") -> List[pb.Position]:
        """Open positions, all or of one symbol."""
        everything = list((await self.account.opened_orders(connection_id=connection_id)).positions)
        if symbol is None:
            return everything
        symbol_id = (await self.symbol(symbol, connection_id=connection_id)).id
        return [p for p in everything if p.symbol_id == symbol_id]

    @_on_connection
    async def order(self, symbol: str, side: str, type: str, quantity: Number, price: Optional[Number] = None, stop_loss: Optional[Number] = None,
                    take_profit: Optional[Number] = None, client_request_id: Optional[str] = None, *, connection_id: str = "",
                    timeout: Optional[float] = None) -> TradeCommand:
        """Places an order. ``quantity`` is in UNITS. Sent exactly once.

        The answer is often only SUBMITTED. Call :meth:`wait_for_result` before you use the position id.
        """
        if side not in ("buy", "sell"):
            raise ValueError("side must be buy or sell")
        if type not in ("market", "limit", "stop"):
            raise ValueError("type must be market, limit or stop")
        if type == "market" and price is not None:
            raise ValueError("a market order has no price")
        if type != "market" and price is None:
            raise ValueError("price is required for limit and stop orders")
        request = pb.PlaceOrderRequest(
            client_request_id=_request_id(client_request_id or ""), side=side, type=type, quantity=positive(quantity, "quantity"),
            price=None if price is None else positive(price, "price"),
            stop_loss=None if stop_loss is None else positive(stop_loss, "stop_loss"),
            take_profit=None if take_profit is None else positive(take_profit, "take_profit"))
        try:
            request.symbol_id = (await self.symbol(symbol, connection_id=connection_id)).id
        except ApiException as error:  # nothing was sent
            error.client_request_id = request.client_request_id
            raise
        return await self.account.order_send(request, connection_id=connection_id, timeout=timeout)

    def wait_for_result(self, command: Union[TradeCommand, pb.Command], timeout: float = 45.0, *, poll_interval: float = 0.5,
                        connection_id: Optional[str] = None) -> Coroutine[Any, Any, TradeCommand]:
        """Waits for the final state of a command: COMPLETED, REJECTED or EXPIRED_BEFORE_DISPATCH. It only reads; it never sends a trade.

        It asks on the connection the trade was sent on, and goes on asking through short outages. When the time is over it returns the last known
        command, which may still say SUBMITTED or EXECUTION_UNKNOWN: that is neither success nor failure, so check your positions and orders.
        A limit or stop order that is waiting in the market stays SUBMITTED; it is returned as soon as its order id is known.
        COMPLETED means "processing finished", not "fully filled".
        cTrader can settle only OrderSend this way. After a lost answer of the other four calls read the positions and orders.
        """
        where = self._where(command.operation, command.client_request_id, connection_id, getattr(command, "connection_id", None))
        return self._wait(command, command.operation, command.client_request_id, timeout, poll_interval, where)

    def wait_for(self, operation: str, client_request_id: str, timeout: float = 45.0, *, poll_interval: float = 0.5,
                 connection_id: Optional[str] = None) -> Coroutine[Any, Any, TradeCommand]:
        """Like :meth:`wait_for_result`, when you have only the operation (for example ``OrderSend``) and the request id.

        When this account object used the request id on several connections, give ``connection_id``: without it ``AMBIGUOUS_REQUEST_ID`` is raised.
        """
        return self._wait(None, operation, client_request_id, timeout, poll_interval, self._where(operation, client_request_id, connection_id, None))

    def resolve_outcome(self, lost: Union[TradeOutcomeUnknown, TradeCommand, pb.Command], timeout: float = 45.0, *, poll_interval: float = 0.5,
                        no_record_after: float = 5.0) -> Coroutine[Any, Any, Optional[TradeCommand]]:
        """Finds out what became of a trade whose answer was lost, or of a command that is not final. It only reads; it never sends the trade again.

        It always asks the connection the trade was sent on. It returns the command (see :meth:`wait_for_result`), or None when the service has no record
        of the trade. None alone does not prove that nothing happened: check your positions and orders too.
        When the service cannot be reached in time, the original :class:`TradeOutcomeUnknown` is raised again.
        """
        if isinstance(lost, TradeOutcomeUnknown):
            return self._resolve(lost, timeout, poll_interval, no_record_after)
        return self.wait_for_result(lost, timeout, poll_interval=poll_interval)

    def _where(self, operation: str, client_request_id: str, given: Optional[str], known: Optional[str]) -> str:
        if given is not None or known is not None:
            return self._pin(known if given is None else given)
        sent_on = list(self.account._sent_on(operation, client_request_id))
        if len(sent_on) > 1:
            raise ApiException("AMBIGUOUS_REQUEST_ID", f"AMBIGUOUS_REQUEST_ID: {operation} {client_request_id} was sent on {len(sent_on)} connections. Give connection_id.",
                               grpc.StatusCode.FAILED_PRECONDITION, client_request_id=client_request_id)
        return self._pin(sent_on[0] if sent_on else None)

    def _settled(self, command: Union[TradeCommand, pb.Command], connection: str) -> bool:
        if command.state in _FINAL:
            return True
        order_type = command.confirmed_order.type or self.account._sent_on(command.operation, command.client_request_id).get(connection, "")
        return command.state == pb.SUBMITTED and command.operation == "OrderSend" and bool(command.order_id) and order_type in ("limit", "stop")

    async def _wait(self, last: Any, operation: str, client_request_id: str, timeout: float, poll_interval: float, connection: str) -> Any:
        seconds(poll_interval, "poll_interval")
        until = time.monotonic() + seconds(timeout, "timeout", zero=True)
        if last is not None and self._settled(last, connection):
            return last if isinstance(last, TradeCommand) else TradeCommand(last, connection)
        while True:
            failure: Optional[ApiException] = None
            try:
                last = await self._ask(operation, client_request_id, connection, until)
                if self._settled(last, connection):
                    return last
            except ApiException as error:
                failure = error
                error.client_request_id = client_request_id
                if not _keep_asking(error):
                    raise
            if time.monotonic() + poll_interval >= until:
                if last is None and failure is not None:
                    raise failure
                return last if isinstance(last, TradeCommand) else TradeCommand(last, connection)
            await asyncio.sleep(poll_interval)

    async def _resolve(self, lost: TradeOutcomeUnknown, timeout: float, poll_interval: float, no_record_after: float) -> Optional[TradeCommand]:
        seconds(poll_interval, "poll_interval")
        seconds(no_record_after, "no_record_after", zero=True)
        started = time.monotonic()
        until = started + seconds(timeout, "timeout", zero=True)
        connection = self._pin(lost.connection_id)
        last: Optional[TradeCommand] = None
        while True:
            missing = False
            try:
                last = await self._ask(lost.operation, lost.client_request_id, connection, until)
                if self._settled(last, connection):
                    return last
            except ApiException as error:
                missing = error.status_code is grpc.StatusCode.NOT_FOUND and error.message == _NO_RECORD
                if missing and time.monotonic() - started >= no_record_after:
                    return last
                if not missing and not _keep_asking(error):
                    raise lost from error
            if time.monotonic() + poll_interval >= until:
                if last is None and not missing:
                    raise lost
                return last
            await asyncio.sleep(poll_interval)

    async def _ask(self, operation: str, client_request_id: str, connection: str, until: float) -> TradeCommand:
        return await self.account.get_command(operation, client_request_id, connection_id=connection, timeout=max(until - time.monotonic(), 0.5))

    @_on_connection
    async def market_order_and_wait(self, symbol: str, side: str, quantity: Number, timeout: float = 45.0, *, poll_interval: float = 0.5,
                                    connection_id: str = "") -> TradeResult:
        """Sends a market order once, waits for its result and finds the position with its real size.

        ``position`` is the one the broker named for this order, never a guess. It is None when the broker named none or it is not in the list: then look
        at ``candidates`` and ``older_changed``. If the state is not REJECTED or EXPIRED_BEFORE_DISPATCH, a position may be open: check.
        On an account that nets positions the order can change an older position: then ``is_new`` is False. Do not close or protect it as if it were yours.
        When the answer is lost it asks what happened. If that stays unknown, or the wait is cancelled or fails after the order was sent,
        :class:`TradeOutcomeUnknown` is raised, so the request id is never lost.
        """
        seconds(poll_interval, "poll_interval")
        until = time.monotonic() + seconds(timeout, "timeout")
        try:
            instrument = await asyncio.wait_for(self.symbol(symbol, connection_id=connection_id), _left(until))
            snapshot = await self.account.opened_orders(connection_id=connection_id, timeout=_left(until))
        except asyncio.TimeoutError as error:
            raise ApiException("DEADLINE_EXCEEDED", "the time was over before the order was sent", grpc.StatusCode.DEADLINE_EXCEEDED) from error
        before = {p.id: (p.side, to_decimal(p.quantity)) for p in snapshot.positions if p.symbol_id == instrument.id}
        request_id = _request_id("")
        connection, before_cancels = str(connection_id), _cancels()
        command: Any = None
        lost: Optional[TradeOutcomeUnknown] = None
        try:
            command = await self.order(symbol, side, "market", quantity, client_request_id=request_id, connection_id=connection_id, timeout=_left(until))
        except TradeOutcomeUnknown as error:
            if error.stopped:
                raise
            lost = error
        # From here on the order may be executed: nothing may hide its request id.
        try:
            if lost is not None:
                command = await self._resolve(lost, _left(until), poll_interval, 5.0)
                if command is None:
                    raise lost
            else:
                command = await self.wait_for_result(command, _left(until), poll_interval=poll_interval, connection_id=connection_id)
            result = await self._find_position(command, side, Decimal(quantity), instrument.id, before, until, poll_interval, connection_id)
            if _cancels() > before_cancels and command.state not in _FINAL:  # Ctrl+C while this code runs: Python would throw the result away
                raise asyncio.CancelledError("this task was asked to stop")
            return result
        except TradeOutcomeUnknown:
            raise
        except asyncio.CancelledError as error:
            raise TradeOutcomeUnknown("OrderSend", request_id, connection, grpc.StatusCode.CANCELLED, error) from error
        except Exception as error:
            raise TradeOutcomeUnknown("OrderSend", request_id, connection, getattr(error, "status_code", grpc.StatusCode.UNKNOWN), error) from error

    async def _find_position(self, command: TradeCommand, side: str, wanted: Decimal, symbol_id: str, before: Dict[str, _Before],
                             until: float, poll_interval: float, connection: str) -> TradeResult:
        if command.state in (pb.REJECTED, pb.EXPIRED_BEFORE_DISPATCH):
            return TradeResult(command, None, None, None)
        result = TradeResult(command, None, None, None)
        # The broker may show the position a moment later than the command.
        show_until = time.monotonic() + min(_left(until), 5.0)
        while True:
            try:
                snapshot = await self.account.opened_orders(connection_id=connection, timeout=_left(show_until))
                result = self._match(command, side, wanted, before, list(snapshot.positions), symbol_id)
                if result.position is not None or result.candidates or result.older_changed:
                    return result
            except ApiException as error:
                if not _keep_asking(error):
                    raise
            if time.monotonic() + poll_interval >= show_until:
                return result
            await asyncio.sleep(poll_interval)

    @staticmethod
    def _match(command: TradeCommand, side: str, wanted: Decimal, before: Dict[str, _Before], positions: List[pb.Position], symbol_id: str) -> TradeResult:
        now = {p.id: p for p in positions if p.symbol_id == symbol_id}
        position_id = command.position_id or command.confirmed_position.id
        older_changed = any(_shrank(old, now.get(id)) for id, old in before.items())
        position = next((p for p in positions if position_id and p.id == position_id), None)
        if position is None:
            # Only an id the broker gave makes a position this order's. Another trade can open one of the same size at the same time.
            candidates = [p for p in now.values() if p.id not in before or _changed(before[p.id], p)]
            return TradeResult(command, None, None, None, candidates, older_changed)
        size, is_new = to_decimal(position.quantity), position.id not in before
        old_side, old_size = before.get(position.id, (side, Decimal(0)))
        filled: Optional[Decimal] = None
        if position.side == side and old_side == side and size is not None and old_size is not None and size > old_size:
            filled = size - old_size
        # Otherwise the order reduced or turned an older position. And more than was wanted means that somebody else traded too: nobody can tell.
        if filled is not None and filled > wanted:
            filled = None
        return TradeResult(command, position, filled, is_new, [], older_changed)


def _left(until: float) -> float:
    return max(until - time.monotonic(), 0.5)


def _changed(old: _Before, position: pb.Position) -> bool:
    return old != (position.side, to_decimal(position.quantity))


def _shrank(old: _Before, position: Optional[pb.Position]) -> bool:
    if position is None or position.side != old[0]:
        return True
    size = to_decimal(position.quantity)
    return size is not None and old[1] is not None and size < old[1]


def _keep_asking(error: ApiException) -> bool:
    if error.code == "ACCOUNT_CLOSED":
        return False
    if not error.from_server:
        return True  # a reset or a proxy page: the service has not answered yet
    return error.status_code in _KEEP_ASKING or error.code in ("RATE_LIMITED", "AUTHORITY_BUSY")
