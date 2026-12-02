"""Low layer: one method per call of the MetaRPC CTrader API."""
from __future__ import annotations

import asyncio
import functools
import http.client
import json
import logging
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections import OrderedDict
from dataclasses import dataclass, field
from typing import Any, AsyncIterator, Callable, Coroutine, Iterable, List, Optional, Set, Tuple, TypeVar, cast
from typing import Awaitable, Dict

import grpc

from .. import ctrader_pb2 as pb
from .. import ctrader_pb2_grpc as rpc
from .errors import ApiException, TradeOutcomeUnknown, is_refusal, stream_may_continue
from .values import need_id, need_positive

_LOG = logging.getLogger("MetaRpcCTrader")
_GUID = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}|[0-9a-fA-F]{32}")
_REQUEST_ID = re.compile(r"[A-Za-z0-9_-]{8,100}")
_READ_TRIES = 3
_REMEMBERED_TRADES = 10_000
_CHANNEL_OPTIONS = (
    # gRPC must not send anything a second time on its own. Only _read below repeats a call, and it only handles reads.
    ("grpc.enable_retries", 0),
    ("grpc.service_config_disable_resolution", 1),
    ("grpc.initial_reconnect_backoff_ms", 250),
    ("grpc.max_reconnect_backoff_ms", 10_000),
    # One connection per account object. By default gRPC shares one between all objects, and they would share its limit of open calls.
    ("grpc.use_local_subchannel_pool", 1),
    # A dead network link is noticed: a ping every 20 s while a call or stream is open, and 10 s for its answer.
    ("grpc.keepalive_time_ms", 20_000),
    ("grpc.keepalive_timeout_ms", 10_000),
    ("grpc.http2.ping_timeout_ms", 10_000),  # without this one gRPC waits 60 s for the answer, whatever keepalive_timeout_ms says
    ("grpc.http2.max_pings_without_data", 0),
)

#: Called as (stream name, reason) before a stream subscribes again.
ReconnectCallback = Callable[[str, ApiException], Any]
_F = TypeVar("_F", bound=Callable[..., Coroutine[Any, Any, Any]])

#: Sends one REST request: (method, url, headers, body, time limit in seconds) -> (HTTP status, text).
RestTransport = Callable[[str, str, Dict[str, str], Optional[bytes], float], Awaitable[Tuple[int, str]]]


@dataclass(frozen=True)
class CTraderSignIn:
    """A started browser sign-in. Open ``authorize_url`` in the account owner's browser. Keep both values private."""

    authorize_url: str = field(repr=False)
    state: str = field(repr=False)


def _on_connection(method: _F) -> _F:
    """Takes the connection id the moment the method is called, before anything waits. A later connect never moves the call."""
    @functools.wraps(method)
    def call(self: Any, *args: Any, connection_id: Optional[str] = None, **kwargs: Any) -> Any:
        return method(self, *args, connection_id=self.id if connection_id is None else connection_id, **kwargs)
    return cast(_F, call)


class CTraderAccount:
    """CTrader on the MetaRPC cloud: one method per API call.

    Reads are tried up to three times when the service is briefly unavailable.
    Trading calls are sent exactly once (see :class:`TradeOutcomeUnknown`).

    Every call belongs to the connection that was current when the call was made. Give ``connection_id`` to use another one.

    An open connection is billed until :meth:`disconnect`. Closing this object or ending the program does not stop it.
    """

    #: Production gRPC endpoint.
    DEFAULT_SERVER = "ct.mrpc.pro:443"

    def __init__(self, api_key: Optional[str] = None, grpc_server: Optional[str] = None, id: Optional[str] = None, *, call_timeout: float = 30.0,
                 stream_silence_timeout: float = 45.0):
        """Creates the client. No network call is made.

        ``api_key``: the argument, else the environment variable ``MRPC_API_KEY``, else ``TRIAL``.
        ``grpc_server``: ``host:port`` (TLS). ``http://`` (no TLS) is accepted only for localhost, 127.0.0.1 and [::1].
        ``id``: a GUID of your own, to keep the same connection id on every run. A trial ignores it.
        ``call_timeout``: time limit of one ordinary call, in seconds.
        ``stream_silence_timeout``: a stream that brings nothing for this many seconds is dropped and opened again.
        """
        self.api_key: str = (api_key or "").strip() or (os.environ.get("MRPC_API_KEY") or "").strip() or "TRIAL"
        self.grpc_server: str = (grpc_server or "").strip() or self.DEFAULT_SERVER
        if id and not _GUID.fullmatch(id):
            raise ValueError("The connection id must be a GUID.")
        #: The current connection id. Set by :meth:`connect`.
        self.id: str = id or ""
        self._chosen_id: str = id or ""
        #: The grant from the last sign-in. Keep it private. With it you can connect again without a new sign-in.
        self.grant_id: str = ""
        #: The broker accounts the last sign-in returned.
        self.accounts: List[pb.ProviderAccount] = []
        self.call_timeout = call_timeout
        self.stream_silence_timeout = stream_silence_timeout
        self._secure, self._target = _parse_server(self.grpc_server)
        self._channel: Optional[grpc.aio.Channel] = None
        self._stubs: Any = None
        self._closed = False
        self._open_streams: Set[Any] = set()
        self._connection_ids: List[str] = []
        self._lost_connects: "OrderedDict[Tuple[str, str], str]" = OrderedDict()
        self._trades: "OrderedDict[Tuple[str, str], Tuple[str, str]]" = OrderedDict()

    async def __aenter__(self) -> "CTraderAccount":
        return self

    async def __aexit__(self, *_: Any) -> None:
        await self.close()

    async def close(self) -> None:
        """Closes the network channel. It does NOT disconnect the account: the connection stays open and billed. Call :meth:`disconnect` first."""
        self._closed = True
        for call in list(self._open_streams):  # older grpcio versions leave open streams waiting
            call.cancel()
        if self._channel is not None:
            channel, self._channel = self._channel, None
            await channel.close()

    @property
    def is_trial(self) -> bool:
        """True when the key is TRIAL: about 15 minutes, 3 connections per sign-in, ids chosen by the service. Never trade unattended with it."""
        return self.api_key == "TRIAL"

    @property
    def connection_ids(self) -> Tuple[str, ...]:
        """The connections this object opened (or may have opened, when an answer was lost) and did not disconnect. Keep them private."""
        return tuple(self._connection_ids)

    # ---------------------------------------------------------------- sign-in

    async def authenticate_with_tokens(self, access_token: str, refresh_token: str = "") -> pb.AuthenticationReply:
        """Signs in with Spotware Open API tokens.

        A refresh token you pass is used up: the service exchanges it at once, and your copies of both tokens stop working. Leave it out when you
        keep your own refresh token, or keep ``grant_id`` and call ``connect(account_id, grant_id)`` next time.
        """
        return await self.authenticate(pb.AuthenticationRequest(access_token=access_token, refresh_token=refresh_token))

    async def begin_browser_sign_in(self, transport: Optional[RestTransport] = None) -> CTraderSignIn:
        """Starts a browser sign-in.

        Open ``authorize_url`` in the browser of the person who owns the account, then call :meth:`complete_browser_sign_in`.
        Never send the address to somebody else.
        """
        reply = await self._rest("POST", "/OAuth/Begin", {"returnUrl": "https://mrpc.pro/my"}, self.call_timeout, transport)
        url, state = _text(reply, "authorizeUrl"), _text(reply, "state")
        if not url.startswith("https://") or not state:
            raise ApiException("OAUTH_RESULT_INVALID", "the service did not send a sign-in address", grpc.StatusCode.UNKNOWN)
        return CTraderSignIn(url, state)

    async def complete_browser_sign_in(self, sign_in: CTraderSignIn, timeout: float = 600.0, *, poll_interval: float = 2.0,
                                       transport: Optional[RestTransport] = None) -> List[pb.ProviderAccount]:
        """Waits until the person finished the browser sign-in. Show them the accounts and let them choose one before connecting.

        Short network and service errors do not end the wait. After an error you may call this again with the same ``sign_in``.
        """
        until = time.monotonic() + timeout
        while True:
            try:
                limit = min(self.call_timeout, max(until - time.monotonic(), 1.0))
                reply = await self._rest("GET", "/OAuth/Result?state=" + urllib.parse.quote(sign_in.state, safe=""), None, limit, transport)
                break
            except ApiException as error:
                if not _keep_polling(error) or time.monotonic() + poll_interval >= until:
                    raise
            await asyncio.sleep(poll_interval)
        grant = _text(reply, "grantId")
        if not grant:
            raise ApiException("OAUTH_RESULT_INVALID", "the service did not send a grant", grpc.StatusCode.UNKNOWN)
        self.grant_id = grant
        self.accounts = [
            pb.ProviderAccount(account_id=_text(a, "accountId"), account_number=_text(a, "accountNumber"), name=_text(a, "name"),
                               currency=_text(a, "currency"), live=a.get("live") is True)
            for a in reply.get("accounts") or []
        ]
        return self.accounts

    async def _rest(self, method: str, path: str, body: Optional[Dict[str, str]], limit: float, transport: Optional[RestTransport]) -> Dict[str, Any]:
        headers = {"APIKey": self.api_key, "Accept": "application/json"}
        data = None
        if body is not None:
            headers["Content-Type"] = "application/json"
            data = json.dumps(body).encode("utf-8")
        url = ("https://" if self._secure else "http://") + self._target + path
        status, text = await (transport or _http)(method, url, headers, data, limit)
        try:
            reply = json.loads(text)
        except ValueError:
            reply = None
        if 200 <= status < 300 and isinstance(reply, dict):
            return reply
        error = reply.get("error") if isinstance(reply, dict) else None
        error = error if isinstance(error, dict) else {}
        reason = _text(error, "reason") or f"HTTP_{status}"
        raise ApiException(reason, _text(error, "message") or reason, grpc.StatusCode.UNKNOWN, http_status=status)

    async def authenticate(self, request: pb.AuthenticationRequest) -> pb.AuthenticationReply:
        """The raw sign-in call. Fills ``grant_id`` and ``accounts``. Not retried."""
        reply = await self._once(self._open().auth.Authenticate, request, "")
        self.grant_id = reply.grant_id
        self.accounts = list(reply.accounts)
        return reply

    def connect(self, account_id: str, grant_id: Optional[str] = None) -> Coroutine[Any, Any, pb.ConnectionData]:
        """Opens one account of the grant and makes it the current connection. Not retried. The connection is billed until :meth:`disconnect`.

        Connecting again does not close the earlier connection: see ``connection_ids``, and disconnect those you do not need.

        The SDK chooses a new connection id for every call (a trial ignores it; ``id`` is always what the service answered). When the answer is lost,
        call ``connect`` again with the same account: it sends the same id, so there will not be a second connection.
        """
        return self._connect(account_id, self.grant_id if grant_id is None else grant_id)

    async def _connect(self, account_id: str, grant: str) -> pb.ConnectionData:
        need_id(account_id, "account_id")
        wanted = self._chosen_id or self._lost_connects.pop((grant, account_id), "") or str(uuid.uuid4())
        self._remember(wanted)
        try:
            reply = await self._call(self._open().connection.Connect, pb.ConnectRequest(grant_id=grant, account_id=account_id), wanted)
        except grpc.aio.AioRpcError as error:
            if is_refusal(error):
                self._forget(wanted)
            else:
                self._lost_connects[(grant, account_id)] = wanted
            raise ApiException.from_rpc(error, connection_id=wanted) from error
        except BaseException:
            self._lost_connects[(grant, account_id)] = wanted
            raise
        self._forget(wanted)
        self._remember(reply.data.id)
        self.grant_id = grant
        self.id = reply.data.id
        return reply.data

    def _remember(self, connection_id: str) -> None:
        if connection_id and connection_id not in self._connection_ids:
            self._connection_ids.append(connection_id)

    def _forget(self, connection_id: str) -> None:
        if connection_id in self._connection_ids:
            self._connection_ids.remove(connection_id)

    @_on_connection
    async def connect_by_token(self, *, connection_id: str = "") -> pb.ConnectionReply:
        """Checks the current connection without opening a new one."""
        return await self._read(self._open().connection.ConnectByToken, pb.Empty(), connection_id)

    @_on_connection
    async def reconnect(self, force: bool = False, *, connection_id: str = "") -> pb.ReconnectReply:
        """Repairs the broker link of the connection. Nothing is sent to the market. Not retried."""
        request = pb.ReconnectRequest(force_reconnection=True) if force else pb.ReconnectRequest()
        return await self._once(self._open().connection.Reconnect, request, connection_id)

    @_on_connection
    async def disconnect(self, *, connection_id: str = "") -> None:
        """Closes a connection (the current one by default) and ends its billing. Open positions and orders stay at the broker. Not retried."""
        try:
            await self._once(self._open().connection.Disconnect, pb.Empty(), connection_id)
        except ApiException as error:
            if error.code == "TERMINAL_INSTANCE_NOT_FOUND":
                self._forget(connection_id)
            raise
        self._forget(connection_id)

    # ---------------------------------------------------------------- reads

    @_on_connection
    async def get_capabilities(self, *, connection_id: str = "") -> pb.CapabilitiesReply:
        """What this deployment supports. Needs no connection."""
        return await self._read(self._open().capabilities.GetCapabilities, pb.Empty(), connection_id)

    @_on_connection
    async def account_summary(self, *, connection_id: str = "") -> pb.AccountSummaryReply:
        """Balance, equity, margin and profit. A missing value means "not available", never zero."""
        return await self._read(self._open().account.AccountSummary, pb.Empty(), connection_id)

    @_on_connection
    async def opened_orders(self, *, connection_id: str = "") -> pb.Snapshot:
        """Open positions and pending orders."""
        return await self._read(self._open().account.OpenedOrders, pb.Empty(), connection_id)

    @_on_connection
    async def history(self, request: pb.HistoryRequest, *, connection_id: str = "") -> pb.HistoryReply:
        """Deals in a time range of at most 31 days. ``limit`` is required: 1 to 1000. Check ``has_more`` and ``coverage``.
        """
        return await self._read(self._open().account.History, request, connection_id)

    @_on_connection
    async def balance_operations(self, request: pb.HistoryRequest, *, connection_id: str = "") -> pb.BalanceOperationsReply:
        """Deposits, withdrawals and other balance operations in a range of at most 31 days."""
        return await self._read(self._open().account.BalanceOperations, request, connection_id)

    @_on_connection
    async def journal(self, *, connection_id: str = "") -> pb.JournalReply:
        """Recent events and commands of this connection."""
        return await self._read(self._open().account.Journal, pb.Empty(), connection_id)

    @_on_connection
    async def symbols(self, *, connection_id: str = "") -> pb.InstrumentsReply:
        """All instruments. Their ids belong to this connection: another account may use the same id for another instrument."""
        return await self._read(self._open().market.Symbols, pb.Empty(), connection_id)

    @_on_connection
    async def symbol_info(self, symbol_id: str, *, connection_id: str = "") -> pb.Instrument:
        """One instrument."""
        need_id(symbol_id, "symbol_id")
        return await self._read(self._open().market.SymbolInfo, pb.SymbolRequest(symbol_id=symbol_id), connection_id)

    @_on_connection
    async def quote(self, symbol_id: str, *, connection_id: str = "") -> pb.Quote:
        """Current bid and ask."""
        need_id(symbol_id, "symbol_id")
        return await self._read(self._open().market.Quote, pb.SymbolRequest(symbol_id=symbol_id), connection_id)

    @_on_connection
    async def required_margin(self, request: pb.RequiredMarginRequest, *, connection_id: str = "") -> pb.RequiredMarginReply:
        """Margin an order would need (when the provider can tell)."""
        return await self._read(self._open().market.RequiredMargin, request, connection_id)

    @_on_connection
    async def bars(self, request: pb.BarsRequest, *, connection_id: str = "") -> pb.BarsReply:
        """Price bars. Periods: M1 M5 M15 M30 H1 H4 D1 W1 MN1. Range at most 31 days, ``limit`` is required: 1 to 1000. Check ``has_more``."""
        return await self._read(self._open().history.Bars, request, connection_id)

    @_on_connection
    async def get_command(self, operation: str, client_request_id: str, *, connection_id: str = "", timeout: Optional[float] = None) -> pb.Command:
        """The stored state of a trading command. Commands belong to the connection they were sent on."""
        need_id(operation, "operation")
        need_id(client_request_id, "client_request_id")
        request = pb.GetCommandRequest(operation=operation, client_request_id=client_request_id)
        return await self._read(self._open().trading.GetCommand, request, connection_id, timeout)

    # ---------------------------------------------------------------- trading: sent exactly once, never replayed

    @_on_connection
    async def order_send(self, request: pb.PlaceOrderRequest, *, connection_id: str = "") -> pb.Command:
        """Places an order. Quantities are UNITS, not lots. Sent exactly once."""
        need_id(request.symbol_id, "symbol_id")
        need_positive(request, "quantity", required=True)
        need_positive(request, "price", "stop_loss", "take_profit")
        if request.type == "market" and request.HasField("price"):
            raise ValueError("a market order has no price")
        return await self._trade("OrderSend", self._open().trading.OrderSend, pb.PlaceOrderRequest(), request, connection_id)

    @_on_connection
    async def order_cancel(self, request: pb.CancelOrderRequest, *, connection_id: str = "") -> pb.Command:
        """Cancels a pending order. Sent exactly once."""
        need_id(request.order_id, "order_id")
        return await self._trade("OrderCancel", self._open().trading.OrderCancel, pb.CancelOrderRequest(), request, connection_id)

    @_on_connection
    async def order_modify(self, request: pb.ModifyOrderRequest, *, connection_id: str = "") -> pb.Command:
        """Changes a pending order. Sent exactly once."""
        need_id(request.order_id, "order_id")
        need_positive(request, "quantity", "price")
        need_positive(request.stop_loss, "value")
        need_positive(request.take_profit, "value")
        return await self._trade("OrderModify", self._open().trading.OrderModify, pb.ModifyOrderRequest(), request, connection_id)

    @_on_connection
    async def position_close(self, request: pb.ClosePositionRequest, *, connection_id: str = "") -> pb.Command:
        """Closes a position or part of it. Sent exactly once.

        The quantity (UNITS) is required. ``close`` of the top layer fills in the whole position.
        """
        need_id(request.position_id, "position_id")
        need_positive(request, "quantity", required=True)
        return await self._trade("PositionClose", self._open().trading.PositionClose, pb.ClosePositionRequest(), request, connection_id)

    @_on_connection
    async def position_modify(self, request: pb.ModifyPositionRequest, *, connection_id: str = "") -> pb.Command:
        """Changes the stop loss or take profit of a position. Sent exactly once."""
        need_id(request.position_id, "position_id")
        if not request.HasField("stop_loss") and not request.HasField("take_profit"):
            raise ValueError("give a stop loss or a take profit")
        need_positive(request.stop_loss, "value")
        need_positive(request.take_profit, "value")
        return await self._trade("PositionModify", self._open().trading.PositionModify, pb.ModifyPositionRequest(), request, connection_id)

    # ---------------------------------------------------------------- streams

    def on_quotes(self, symbol_ids: Iterable[str], *, on_reconnect: Optional[ReconnectCallback] = None,
                  connection_id: Optional[str] = None) -> AsyncIterator[pb.StreamEvent]:
        """Live quotes of 1 to 20 symbols.

        The stream stays on the connection that was current when you called this, also after a later ``connect``. It subscribes again by itself
        after a short outage, a rate limit, a normal end by the service (code ``STREAM_ENDED``) and after silence (code ``STREAM_SILENT``).
        Event sequence numbers then start again, and ``on_reconnect(stream name, reason)`` is called first. The callback runs in the task that reads
        the stream, on the thread of the event loop: keep it short. An error it raises is logged and does not stop the stream.
        """
        ids = [symbol_ids] if isinstance(symbol_ids, str) else list(symbol_ids)
        if not 1 <= len(ids) <= 20:
            raise ValueError("subscribe to 1 to 20 symbols")
        for symbol_id in ids:
            need_id(symbol_id, "symbol_id")
        return self._stream("OnQuotes", pb.SubscribeRequest(symbol_ids=ids), on_reconnect, self.id if connection_id is None else connection_id)

    def on_trade(self, *, on_reconnect: Optional[ReconnectCallback] = None, connection_id: Optional[str] = None) -> AsyncIterator[pb.StreamEvent]:
        """The full list of positions and orders.

        It is sent on every change and is also repeated while nothing changes
        (about once a second).
        Compare it with the previous list to find changes. Reconnects like :meth:`on_quotes`.
        """
        return self._stream("OnTrade", pb.Empty(), on_reconnect, self.id if connection_id is None else connection_id)

    def on_account(self, *, on_reconnect: Optional[ReconnectCallback] = None, connection_id: Optional[str] = None) -> AsyncIterator[pb.StreamEvent]:
        """Account figures, at least once a second. Reconnects like :meth:`on_quotes`."""
        return self._stream("OnAccount", pb.Empty(), on_reconnect, self.id if connection_id is None else connection_id)

    # ---------------------------------------------------------------- plumbing

    def _open(self) -> "_Stubs":
        if self._closed:
            raise RuntimeError("This account object is closed.")
        if self._channel is None:
            # Made here, not in __init__, so that it belongs to the event loop that uses it.
            if self._secure:
                self._channel = grpc.aio.secure_channel(self._target, grpc.ssl_channel_credentials(), options=_CHANNEL_OPTIONS)
            else:
                self._channel = grpc.aio.insecure_channel(self._target, options=_CHANNEL_OPTIONS)
            self._stubs = _Stubs(self._channel)
        return self._stubs

    def _metadata(self, connection_id: str) -> tuple:
        return (("apikey", self.api_key), ("id", connection_id)) if connection_id else (("apikey", self.api_key),)

    async def _call(self, method: Any, request: Any, connection_id: str, timeout: Optional[float] = None) -> Any:
        try:
            limit = self.call_timeout if timeout is None else min(timeout, self.call_timeout)
            return _answered(await method(request, metadata=self._metadata(connection_id), timeout=limit))
        except asyncio.CancelledError as error:
            # close() cancels open calls. That must not look as if the caller's own task had been cancelled.
            cancelling = getattr(asyncio.current_task(), "cancelling", None)  # Python 3.11 and newer
            if self._closed and not (cancelling and cancelling()):
                raise _account_closed() from error
            raise

    async def _once(self, method: Any, request: Any, connection_id: str) -> Any:
        try:
            return await self._call(method, request, connection_id)
        except grpc.aio.AioRpcError as error:
            raise ApiException.from_rpc(error, connection_id=connection_id) from error

    async def _read(self, method: Any, request: Any, connection_id: str, timeout: Optional[float] = None) -> Any:
        attempt = 1
        while True:
            try:
                return await self._call(method, request, connection_id, timeout)
            except grpc.aio.AioRpcError as error:
                if error.code() is not grpc.StatusCode.UNAVAILABLE or attempt >= _READ_TRIES:
                    raise ApiException.from_rpc(error, connection_id=connection_id) from error
            await asyncio.sleep(0.25 * attempt)
            attempt += 1

    async def _trade(self, operation: str, method: Any, copy: Any, request: Any, connection_id: str) -> pb.Command:
        copy.CopyFrom(request)  # the caller's request is never changed
        copy.client_request_id = request_id = _request_id(copy.client_request_id)
        self._trades[(operation, request_id)] = (connection_id, getattr(copy, "type", ""))
        if len(self._trades) > _REMEMBERED_TRADES:
            self._trades.popitem(last=False)
        call = method(copy, metadata=self._metadata(connection_id), timeout=self.call_timeout)
        # From here on the request may be on its way. Whatever goes wrong, it is never sent again.
        try:
            command = _answered(await call)
        except grpc.aio.AioRpcError as error:
            if is_refusal(error):
                raise ApiException.from_rpc(error, request_id, connection_id) from error
            raise TradeOutcomeUnknown(operation, request_id, connection_id, error.code(), error) from error
        except asyncio.CancelledError as error:
            # A cancelled or timed out task. Not passed on as it is: the caller would lose the request id of a trade that may have happened.
            raise TradeOutcomeUnknown(operation, request_id, connection_id, grpc.StatusCode.CANCELLED, error) from error
        except Exception as error:
            raise TradeOutcomeUnknown(operation, request_id, connection_id, grpc.StatusCode.UNKNOWN, error) from error
        if not command.operation and command.state == pb.COMMAND_STATE_UNSPECIFIED:  # "OK" without a command proves nothing
            raise TradeOutcomeUnknown(operation, request_id, connection_id, grpc.StatusCode.UNKNOWN)
        return command

    def _sent_trade(self, operation: str, client_request_id: str) -> Tuple[Optional[str], str]:
        """The connection and the order type of a trade this object sent."""
        return self._trades.get((operation, client_request_id), (None, ""))

    async def _stream(self, name: str, request: Any, on_reconnect: Optional[ReconnectCallback], connection_id: str) -> AsyncIterator[pb.StreamEvent]:
        wait = 0.5
        while True:
            call = getattr(self._open().streams, name)(request, metadata=self._metadata(connection_id))
            self._open_streams.add(call)
            reading: Optional[asyncio.Future] = None
            lost: Optional[ApiException] = None
            try:
                while lost is None:
                    # A task of its own, so that only the caller's cancel ever arrives here as a cancel. Not "async for event in call": that makes the
                    # call refer to itself, and the socket then stays open after close() until Python's garbage collector happens to run.
                    reading = asyncio.ensure_future(call.read())
                    await asyncio.wait((reading,), timeout=self.stream_silence_timeout)
                    if not reading.done():
                        lost = ApiException("STREAM_SILENT", "STREAM_SILENT: nothing arrived for too long; subscribing again.", grpc.StatusCode.DEADLINE_EXCEEDED)
                        break
                    if reading.cancelled():
                        if self._closed:
                            raise _account_closed()
                        lost = ApiException("CANCELLED", "the stream was cancelled; subscribing again.", grpc.StatusCode.CANCELLED)
                        break
                    event = reading.result()
                    if event is grpc.aio.EOF:
                        # The service ends streams normally when it is updated. The client is expected to subscribe again.
                        lost = ApiException("STREAM_ENDED", "STREAM_ENDED: the service ended the stream; subscribing again.", grpc.StatusCode.OK)
                        break
                    wait = 0.5
                    yield _answered(event)
            except grpc.aio.AioRpcError as error:
                lost = ApiException.from_rpc(error, connection_id=connection_id)
                if self._closed:
                    raise _account_closed() from error
                if not stream_may_continue(error):
                    raise lost from error
            finally:
                self._open_streams.discard(call)
                call.cancel()
                if reading is not None and not reading.cancel() and not reading.cancelled():
                    reading.exception()  # seen: no "never retrieved" warning
                reading = None
            if on_reconnect is not None:
                try:
                    on_reconnect(name, lost)
                except Exception:
                    _LOG.exception("The on_reconnect callback of %s failed. The stream goes on.", name)
            await asyncio.sleep(wait)
            wait = min(wait * 2, 10.0)
            if self._closed:
                raise _account_closed()


class _Stubs:
    def __init__(self, channel: grpc.aio.Channel):
        self.auth = rpc.AuthenticationStub(channel)
        self.connection = rpc.ConnectionStub(channel)
        self.account = rpc.AccountHelperStub(channel)
        self.market = rpc.MarketInfoStub(channel)
        self.trading = rpc.TradingHelperStub(channel)
        self.history = rpc.QuoteHistoryStub(channel)
        self.streams = rpc.SubscriptionServiceStub(channel)
        self.capabilities = rpc.CapabilitiesStub(channel)


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """The API key must not follow a redirect to another host."""

    def redirect_request(self, *_: Any, **__: Any) -> None:
        return None


async def _http(method: str, url: str, headers: Dict[str, str], body: Optional[bytes], limit: float) -> Tuple[int, str]:
    def send() -> Tuple[int, str]:
        request = urllib.request.Request(url, data=body, headers=headers, method=method)
        try:
            with urllib.request.build_opener(_NoRedirect).open(request, timeout=limit) as response:
                return response.status, response.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as error:
            with error:
                return error.code, error.read().decode("utf-8", "replace")
        except (OSError, http.client.HTTPException) as error:
            raise ApiException("UNAVAILABLE", "the service could not be reached", grpc.StatusCode.UNAVAILABLE) from error
    return await asyncio.to_thread(send)


def _keep_polling(error: ApiException) -> bool:
    if error.code.startswith("OAUTH_"):
        return error.code in ("OAUTH_PENDING", "OAUTH_RATE_LIMITED")
    return error.status_code is grpc.StatusCode.UNAVAILABLE or error.http_status in (429, 502, 503, 504)


def _text(values: Dict[str, Any], name: str) -> str:
    value = values.get(name)
    return value if isinstance(value, str) else ""


def _account_closed() -> ApiException:
    return ApiException("CANCELLED", "the account object was closed", grpc.StatusCode.CANCELLED)


def _answered(reply: Any) -> Any:
    if reply is None:  # grpcio returns None when it cannot read the answer
        raise ApiException("INTERNAL", "the answer of the service could not be read", grpc.StatusCode.INTERNAL)
    return reply


def _request_id(given: str) -> str:
    if not given:
        return uuid.uuid4().hex
    if not _REQUEST_ID.fullmatch(given):
        raise ValueError("client_request_id must be 8 to 100 characters of A-Z a-z 0-9 _ -")
    return given


def _parse_server(server: str) -> Tuple[bool, str]:
    secure, target = True, server
    if server.startswith("https://"):
        target = server[len("https://"):]
    elif server.startswith("http://"):
        secure, target = False, server[len("http://"):]
    target = target.rstrip("/")
    found = re.fullmatch(r"(\[[0-9a-fA-F:.]+\]|[A-Za-z0-9._-]+)(?::(\d{1,5}))?", target)
    if not found:
        raise ValueError("grpc_server must look like host:port")
    if not secure and found.group(1).lower() not in ("localhost", "127.0.0.1", "[::1]"):
        raise ValueError("http:// (no TLS) is accepted only for localhost, 127.0.0.1 and [::1]: the key and the password would travel unprotected")
    return secure, target if found.group(2) else target + (":443" if secure else ":80")
