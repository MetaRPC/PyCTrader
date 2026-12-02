"""Low layer: one method per call of the MetaRPC CTrader API."""
from __future__ import annotations

import asyncio
import functools
import http.client
import json
import os
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections import OrderedDict
from typing import Any, Callable, Coroutine, Dict, Iterable, List, Optional, Set, Tuple, TypeVar, cast
from typing import Awaitable

import grpc

from .. import ctrader_pb2 as pb
from .. import ctrader_pb2_grpc as rpc
from .errors import ApiException, TradeOutcomeUnknown, account_closed, is_refusal, reason_of
from .stream import EventStream, ReconnectCallback, _Feed
from .values import TradeCommand, need_id, need_positive, seconds

_GUID = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}|[0-9a-fA-F]{32}")
_PRINTABLE = re.compile(r"[\x21-\x7e]*")
_REQUEST_ID = re.compile(r"[A-Za-z0-9_-]{8,100}")
_READ_TRIES = 3
_REMEMBERED_TRADES = 10_000
_DISCONNECT_LIMIT = 10.0
_SETTLE = 5.0  # after a connect without an answer, "not found" is believed only when it stays like that for so long
_GRACE = 5.0  # gRPC keeps the time limits itself; this is the extra time before the SDK stops waiting for gRPC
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

_F = TypeVar("_F", bound=Callable[..., Coroutine[Any, Any, Any]])

#: Sends one REST request: (method, url, headers, body, time limit in seconds) -> (HTTP status, text).
RestTransport = Callable[[str, str, Dict[str, str], Optional[bytes], float], Awaitable[Tuple[int, str]]]


class CTraderSignIn:
    """A started browser sign-in. Open ``authorize_url`` in the account owner's browser. Keep both values private."""

    __slots__ = ("authorize_url", "state")

    def __init__(self, authorize_url: str, state: str):
        self.authorize_url, self.state = authorize_url, state

    def __repr__(self) -> str:
        return "<CTraderSignIn>"

    def __getstate__(self) -> Dict[str, str]:
        return {"hidden": "yes"}  # for tools that dump objects (not empty: jsonpickle would then read the fields itself). To keep a sign-in, save authorize_url and state yourself, as secrets

    def __setstate__(self, state: Any) -> None:
        raise TypeError("a sign-in cannot be restored this way; make a new one from authorize_url and state")


class _Connection(str):
    """A connection id, and which of its lives is meant: the same id can be disconnected and opened again for another account."""

    life: int
    lists: int


def _on_connection(method: _F) -> _F:
    """Takes the connection the moment the method is called, before anything waits. A later connect never moves the call."""
    @functools.wraps(method)
    def call(self: Any, *args: Any, connection_id: Optional[str] = None, **kwargs: Any) -> Any:
        return method(self, *args, connection_id=self._pin(connection_id), **kwargs)
    return cast(_F, call)


class CTraderAccount:
    """CTrader on the MetaRPC cloud: one method per API call.

    Reads are tried up to three times when the service is briefly unavailable.
    Trading calls are sent exactly once (see :class:`TradeOutcomeUnknown`).

    Every call belongs to the connection that was current when the call was made. Give ``connection_id`` to use another one.
    Use one account object in one event loop.

    An open connection is billed until :meth:`disconnect`. Closing this object or ending the program does not stop it.
    """

    # Not in vars(): loggers that write all fields must not show the key, the grant or a connection id.
    __slots__ = ("api_key", "id", "grant_id", "_chosen_id", "_lives", "_lists", "_account_of", "_switching", "_connection_ids", "_lost_connects", "_unclear", "_connecting", "_trades",
                 "__dict__", "__weakref__")

    #: Production gRPC endpoint.
    DEFAULT_SERVER = "ct.mrpc.pro:443"

    def __init__(self, api_key: Optional[str] = None, grpc_server: Optional[str] = None, id: Optional[str] = None, *, call_timeout: float = 30.0,
                 stream_silence_timeout: float = 45.0):
        """Creates the client. No network call is made.

        ``api_key``: the argument, else the environment variable ``MRPC_API_KEY``, else ``TRIAL``.
        ``grpc_server``: ``host:port`` (TLS). ``http://`` (no TLS) is accepted only for localhost, 127.0.0.1 and [::1].
        ``id``: a GUID of your own, to keep the same connection id on every run. A trial ignores it.
        ``call_timeout``: time limit of one ordinary call, in seconds (more than 0, at most 86400).
        ``stream_silence_timeout``: a stream that brings nothing for this many seconds (more than 0, at most 86400) is dropped and opened again.
        """
        self.api_key: str = (api_key or "").strip() or (os.environ.get("MRPC_API_KEY") or "").strip() or "TRIAL"
        if not _PRINTABLE.fullmatch(self.api_key):
            raise ValueError("The API key contains characters that no key has.")
        self.grpc_server: str = (grpc_server or "").strip() or self.DEFAULT_SERVER
        if id and not _GUID.fullmatch(id):
            raise ValueError("The connection id must be a GUID.")
        #: The current connection id. Set by :meth:`connect`.
        self.id: str = _canonical(id or "")
        self._chosen_id: str = self.id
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
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._open_streams: Set[Any] = set()
        self._open_calls: Set[Any] = set()
        self._lives: Dict[str, int] = {}
        self._lists: Dict[str, int] = {}
        self._account_of: Dict[str, str] = {}
        self._switching: Dict[str, asyncio.Future] = {}
        self._connection_ids: List[str] = []
        self._unclear: Set[str] = set()  # a connect with this id had no clear answer
        self._connecting: Dict[str, asyncio.Task] = {}
        self._lost_connects: "OrderedDict[Tuple[str, str], str]" = OrderedDict()
        self._trades: "OrderedDict[Tuple[str, str], Dict[str, str]]" = OrderedDict()

    def __repr__(self) -> str:
        return f"<{type(self).__name__} {self.grpc_server}>"

    def __getstate__(self) -> Dict[str, str]:
        return {"grpc_server": self.grpc_server}  # for tools that dump objects: no key, no grant, no connection id

    def __setstate__(self, state: Any) -> None:
        raise TypeError("an account object cannot be restored; make a new one")

    @property
    def call_timeout(self) -> float:
        """Time limit of one ordinary call, in seconds."""
        return self._call_timeout

    @call_timeout.setter
    def call_timeout(self, value: float) -> None:
        self._call_timeout = seconds(value, "call_timeout")

    @property
    def stream_silence_timeout(self) -> float:
        """A stream that brings nothing for this many seconds is dropped and opened again."""
        return self._stream_silence_timeout

    @stream_silence_timeout.setter
    def stream_silence_timeout(self, value: float) -> None:
        self._stream_silence_timeout = seconds(value, "stream_silence_timeout")

    async def __aenter__(self) -> "CTraderAccount":
        return self

    async def __aexit__(self, *_: Any) -> None:
        await self.close()

    async def close(self) -> None:
        """Closes the network channel. It does NOT disconnect the account: the connection stays open and billed.

        Call :meth:`disconnect_all` first.
        """
        self._closed = True
        for call in list(self._open_streams):  # older grpcio versions leave open streams waiting
            call.cancel()
        if self._open_calls and self._loop is asyncio.get_running_loop():
            for call in list(self._open_calls):
                _end_call(call)  # channel.close() would abandon them, see _finish_call
            until = time.monotonic() + 1.0
            while self._open_calls and time.monotonic() < until:
                await asyncio.sleep(0.01)
        if self._channel is not None:
            channel, self._channel = self._channel, None
            if self._loop is asyncio.get_running_loop():  # the channel of another loop cannot be closed from here
                await channel.close()
                await _last_events()

    @property
    def is_trial(self) -> bool:
        """True when the key is TRIAL: about 15 minutes, 3 connections per sign-in, ids chosen by the service. Never trade unattended with it."""
        return self.api_key == "TRIAL"

    @property
    def connection_ids(self) -> Tuple[str, ...]:
        """The connections this object opened (or may have opened, when an answer was lost) or used, and did not disconnect. Keep them private.

        An id of your own counts from the first call or stream that is sent with it: after a restart it may still be open.
        """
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
        seconds(poll_interval, "poll_interval")
        until = time.monotonic() + seconds(timeout, "timeout", zero=True)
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
        try:
            # The limit covers everything: the address lookup, the headers and the whole body.
            status, text = await asyncio.wait_for((transport or _http)(method, url, headers, data, limit), limit)
        except asyncio.TimeoutError as error:
            raise ApiException("UNAVAILABLE", "the service did not answer in time", grpc.StatusCode.UNAVAILABLE) from error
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

        When you stop the task meanwhile (Ctrl+C, a time limit), the call that was sent goes on in the background, at most ``call_timeout``, so that
        :meth:`disconnect_all` can close what it opened. The connection does not become the current one then.
        """
        return self._connect(account_id, self.grant_id if grant_id is None else grant_id)

    async def _connect(self, account_id: str, grant: str) -> pb.ConnectionData:
        need_id(account_id, "account_id")
        stubs = self._open()
        lost = self._lost_connects.pop((grant, account_id), "")
        wanted = self._chosen_id or lost or str(uuid.uuid4())
        try:
            while (other := self._connecting.get(wanted)) is not None:  # two connects with the same id: one after the other
                await asyncio.wait((other,))
            self._open()
        except BaseException:  # nothing was sent
            if lost:
                self._lost_connects[(grant, account_id)] = lost
            raise
        # A task of its own: a stop of the caller must not cancel a Connect that was sent. A Disconnect could then overtake it.
        task = self._connecting[wanted] = asyncio.ensure_future(self._send_connect(stubs, account_id, grant, wanted, bool(lost)))
        try:
            data = await asyncio.shield(task)
        except asyncio.CancelledError:
            if not task.done() or task.cancelled():
                self._lost_connects[(grant, account_id)] = wanted
            task.add_done_callback(lambda t: t.cancelled() or t.exception())  # seen: no "never retrieved" warning
            raise
        self.grant_id = grant
        self.id = data.id
        return data

    async def _send_connect(self, stubs: "_Stubs", account_id: str, grant: str, wanted: str, lost: bool) -> pb.ConnectionData:
        created = wanted not in self._connection_ids
        self._remember(wanted)
        switching: Optional[asyncio.Future] = None
        if self._account_of.get(wanted, account_id) != account_id:
            # The id was open for another account, or was disconnected. Calls of that account wait until it is clear whether the id now belongs to the new one.
            switching = self._switching[wanted] = asyncio.get_running_loop().create_future()
        try:
            reply = await self._call(stubs.connection.Connect, pb.ConnectRequest(grant_id=grant, account_id=account_id), wanted)
        except grpc.aio.AioRpcError as error:
            if not is_refusal(error):
                self._lost_connects[(grant, account_id)] = wanted
                self._unclear.add(wanted)
                self._new_life(wanted, account_id)
            elif created:
                self._forget(wanted)  # a refusal says nothing about an id that was there before
            elif lost:
                self._lost_connects[(grant, account_id)] = wanted
            raise ApiException.from_rpc(error, connection_id=wanted) from error
        except BaseException as error:
            self._lost_connects[(grant, account_id)] = wanted
            self._unclear.add(wanted)
            self._new_life(wanted, account_id)
            if isinstance(error, ApiException):
                error.connection_id = wanted
            raise
        else:
            if reply.data.id != wanted:
                self._forget(wanted)
            self._remember(reply.data.id)
            self._unclear.discard(wanted)
            self._unclear.discard(reply.data.id)
            self._new_life(reply.data.id, account_id)
            return reply.data
        finally:
            self._connecting.pop(wanted, None)
            if switching is not None:
                del self._switching[wanted]
                switching.set_result(None)

    def _new_life(self, connection_id: str, account_id: Optional[str]) -> None:
        """After a connect (account_id) or a disconnect (None): kept symbol lists are dropped, and calls for another account end.

        After a disconnect the id is remembered as open for no account (""): whatever is connected next is another life of it.
        """
        self._lists[connection_id] = self._lists.get(connection_id, 0) + 1
        if account_id is None or self._account_of.get(connection_id, account_id) != account_id:
            self._lives[connection_id] = self._lives.get(connection_id, 0) + 1
        self._account_of[connection_id] = account_id or ""

    def _pin(self, connection_id: Optional[str]) -> str:
        chosen = self.id if connection_id is None else connection_id
        if isinstance(chosen, _Connection):
            return chosen
        if not isinstance(chosen, str) or not _PRINTABLE.fullmatch(chosen):
            raise ValueError("a connection id has no spaces, line breaks or other special characters")
        chosen = _canonical(chosen)
        pinned = _Connection(chosen)
        pinned.life, pinned.lists = self._lives.get(chosen, 0), self._lists.get(chosen, 0)
        return pinned

    async def _check(self, connection: str) -> None:
        """Nothing that was started for one account may be sent to another one that now has the same connection id."""
        if not isinstance(connection, _Connection):
            return  # Authenticate and Connect
        while (switching := self._switching.get(connection)) is not None:
            await asyncio.wait((switching,))
        if self._lives.get(connection, 0) != connection.life:
            raise ApiException("CONNECTION_REPLACED", "CONNECTION_REPLACED: this connection was disconnected or opened for another account; nothing was sent.",
                               grpc.StatusCode.FAILED_PRECONDITION, connection_id=str(connection))
        if connection == self._chosen_id or connection == self.id:
            self._remember(str(connection))  # something is sent with it: after a restart it may be open and billed

    def _remember(self, connection_id: str) -> None:
        if connection_id and connection_id not in self._connection_ids:
            self._connection_ids.append(connection_id)

    def _forget(self, connection_id: str) -> None:
        if connection_id in self._connection_ids:
            self._connection_ids.remove(connection_id)
        self._unclear.discard(connection_id)

    @_on_connection
    async def connect_by_token(self, *, connection_id: str = "") -> pb.ConnectionReply:
        """Checks the current connection without opening a new one. It is then in ``connection_ids`` and closed by ``disconnect_all``."""
        reply = await self._read(self._open().connection.ConnectByToken, pb.Empty(), connection_id)
        self._learn(connection_id, reply.data.account_id)
        return reply

    @_on_connection
    async def reconnect(self, force: bool = False, *, connection_id: str = "") -> pb.ReconnectReply:
        """Repairs the broker link of the connection. Nothing is sent to the market. Not retried."""
        request = pb.ReconnectRequest(force_reconnection=True) if force else pb.ReconnectRequest()
        reply = await self._once(self._open().connection.Reconnect, request, connection_id)
        self._learn(connection_id, reply.data.account_id)
        return reply

    def _learn(self, connection_id: str, account_id: str) -> None:
        """The service says that this connection is open for this account (after a restart with an id of your own)."""
        if connection_id and self._account_of.get(connection_id) != "":
            self._remember(str(connection_id))
            self._account_of.setdefault(connection_id, account_id)

    @_on_connection
    async def disconnect(self, *, connection_id: str = "") -> None:
        """Closes a connection (the current one by default) and ends its billing. Open positions and orders stay at the broker. Not retried.

        It is finished, within 10 seconds, also when the task is cancelled meanwhile; the cancel goes on afterwards. It waits for a connect with this id
        that is still on its way, and after a connect without an answer it needs 5 seconds more before it believes "not found".
        """
        await _finish(lambda: self._disconnect(connection_id))

    async def _disconnect(self, connection: str) -> None:
        if (connecting := self._connecting.get(connection)) is not None:
            await asyncio.wait((connecting,))
            connection = self._pin(str(connection))
        settled: Optional[float] = None
        try:
            while True:
                try:
                    await self._once(self._open().connection.Disconnect, pb.Empty(), connection, _DISCONNECT_LIMIT)
                    break
                except ApiException as error:
                    now = time.monotonic()
                    settled = now if settled is None else settled
                    # The Connect that had no answer may still arrive at the service after this Disconnect.
                    if error.code != "TERMINAL_INSTANCE_NOT_FOUND" or connection not in self._unclear or now - settled >= _SETTLE:
                        raise
                await asyncio.sleep(0.5)
        except ApiException as error:
            if error.code == "TERMINAL_INSTANCE_NOT_FOUND":
                self._forget(connection)
                self._new_life(connection, None)
            elif error.status_code in (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED, grpc.StatusCode.UNKNOWN,
                                       grpc.StatusCode.INTERNAL, grpc.StatusCode.CANCELLED):
                self._new_life(connection, None)  # it may be closed
            raise
        self._forget(connection)
        self._new_life(connection, None)

    async def disconnect_all(self) -> List[str]:
        """Closes every connection of ``connection_ids``, also after an error, and returns the ids that could not be closed.

        Those may still be open and billed: try again, or check https://mrpc.pro/my. A connection the service does not know counts as closed.
        It is finished, within about 10 seconds, also when the task is cancelled meanwhile; the cancel goes on afterwards. It first waits for a connect that
        is still on its way, and after a connect without an answer it needs 5 seconds more before it believes "not found".
        """
        return await _finish(self._disconnect_all)

    async def _disconnect_all(self) -> List[str]:
        if self._connecting:
            await asyncio.wait(list(self._connecting.values()))
        ids = list(self._connection_ids)
        async def one(connection_id: str) -> bool:
            until = time.monotonic() + _DISCONNECT_LIMIT
            while True:
                try:
                    await self._disconnect(self._pin(connection_id))
                    return True
                except ApiException as error:
                    if error.code == "TERMINAL_INSTANCE_NOT_FOUND":
                        return True
                    # A short outage: closing a connection twice does no harm.
                    if error.status_code is not grpc.StatusCode.UNAVAILABLE or time.monotonic() + 0.5 >= until:
                        return False
                await asyncio.sleep(0.5)

        closed = await asyncio.gather(*(one(i) for i in ids))
        return [i for i, ok in zip(ids, closed) if not ok]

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
    async def opened_orders(self, *, connection_id: str = "", timeout: Optional[float] = None) -> pb.Snapshot:
        """Open positions and pending orders. ``timeout``: a shorter limit for this call, with its retries."""
        return await self._read(self._open().account.OpenedOrders, pb.Empty(), connection_id, timeout)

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
    async def get_command(self, operation: str, client_request_id: str, *, connection_id: str = "", timeout: Optional[float] = None) -> TradeCommand:
        """The stored state of a trading command. Commands belong to the connection they were sent on.

        ``timeout``: a shorter limit for this call, with its retries.
        """
        need_id(operation, "operation")
        need_id(client_request_id, "client_request_id")
        request = pb.GetCommandRequest(operation=operation, client_request_id=client_request_id)
        command = await self._read(self._open().trading.GetCommand, request, connection_id, timeout)
        order_type = self._trades.get((operation, client_request_id), {}).get(connection_id, "")
        return TradeCommand(command, connection_id, order_type)

    # ---------------------------------------------------------------- trading: sent exactly once, never replayed

    @_on_connection
    async def order_send(self, request: pb.PlaceOrderRequest, *, connection_id: str = "", timeout: Optional[float] = None) -> TradeCommand:
        """Places an order. Quantities are UNITS, not lots. Sent exactly once.

        A task that was asked to stop (Ctrl+C, ``task.cancel()``) sends no new order: ``CancelledError`` is raised instead.
        ``timeout``: a shorter limit for this call.
        """
        need_id(request.symbol_id, "symbol_id")
        need_positive(request, "quantity", required=True)
        need_positive(request, "price", "stop_loss", "take_profit")
        if request.type == "market" and request.HasField("price"):
            raise ValueError("a market order has no price")
        return await self._trade("OrderSend", self._open().trading.OrderSend, pb.PlaceOrderRequest(), request, connection_id, timeout)

    @_on_connection
    async def order_cancel(self, request: pb.CancelOrderRequest, *, connection_id: str = "") -> TradeCommand:
        """Cancels a pending order. Sent exactly once."""
        need_id(request.order_id, "order_id")
        return await self._trade("OrderCancel", self._open().trading.OrderCancel, pb.CancelOrderRequest(), request, connection_id)

    @_on_connection
    async def order_modify(self, request: pb.ModifyOrderRequest, *, connection_id: str = "") -> TradeCommand:
        """Changes a pending order. Sent exactly once."""
        need_id(request.order_id, "order_id")
        need_positive(request, "quantity", "price")
        need_positive(request.stop_loss, "value")
        need_positive(request.take_profit, "value")
        return await self._trade("OrderModify", self._open().trading.OrderModify, pb.ModifyOrderRequest(), request, connection_id)

    @_on_connection
    async def position_close(self, request: pb.ClosePositionRequest, *, connection_id: str = "") -> TradeCommand:
        """Closes a position or part of it. Sent exactly once.

        The quantity (UNITS) is required. ``close`` of the top layer fills in the whole position.
        """
        need_id(request.position_id, "position_id")
        need_positive(request, "quantity", required=True)
        return await self._trade("PositionClose", self._open().trading.PositionClose, pb.ClosePositionRequest(), request, connection_id)

    @_on_connection
    async def position_modify(self, request: pb.ModifyPositionRequest, *, connection_id: str = "") -> TradeCommand:
        """Changes the stop loss or take profit of a position. Sent exactly once."""
        need_id(request.position_id, "position_id")
        if not request.HasField("stop_loss") and not request.HasField("take_profit"):
            raise ValueError("give a stop loss or a take profit")
        need_positive(request.stop_loss, "value")
        need_positive(request.take_profit, "value")
        return await self._trade("PositionModify", self._open().trading.PositionModify, pb.ModifyPositionRequest(), request, connection_id)

    # ---------------------------------------------------------------- streams

    def on_quotes(self, symbol_ids: Iterable[str], *, on_reconnect: Optional[ReconnectCallback] = None,
                  connection_id: Optional[str] = None) -> EventStream:
        """Live quotes of 1 to 20 symbols. A slow reader gets the newest price of every symbol.

        The stream stays on the connection that was current when you called this, also after a later ``connect``. It subscribes again by itself
        after a short outage, a rate limit, a normal end by the service (code ``STREAM_ENDED``) and after silence (code ``STREAM_SILENT``).
        Event sequence numbers then start again, and ``on_reconnect(stream name, reason)`` is called first. The callback runs on the thread
        of the event loop: keep it short. An error it raises is logged and does not stop the stream.
        """
        ids = [symbol_ids] if isinstance(symbol_ids, str) else list(symbol_ids)
        if not 1 <= len(ids) <= 20:
            raise ValueError("subscribe to 1 to 20 symbols")
        for symbol_id in ids:
            need_id(symbol_id, "symbol_id")
        return self._stream("OnQuotes", pb.SubscribeRequest(symbol_ids=ids), on_reconnect, self._pin(connection_id))

    def on_trade(self, *, on_reconnect: Optional[ReconnectCallback] = None, connection_id: Optional[str] = None) -> EventStream:
        """The full list of positions and orders. A slow reader gets the newest list.

        It is sent on every change and is also repeated while nothing changes
        (about once a second).
        Compare it with the previous list to find changes. Reconnects like :meth:`on_quotes`.
        """
        return self._stream("OnTrade", pb.Empty(), on_reconnect, self._pin(connection_id))

    def on_account(self, *, on_reconnect: Optional[ReconnectCallback] = None, connection_id: Optional[str] = None) -> EventStream:
        """Account figures, at least once a second. Reconnects like :meth:`on_quotes`."""
        return self._stream("OnAccount", pb.Empty(), on_reconnect, self._pin(connection_id))

    # ---------------------------------------------------------------- plumbing

    def _open(self) -> "_Stubs":
        if self._closed:
            raise account_closed()
        loop = asyncio.get_running_loop()
        if self._channel is not None and self._loop is not loop:
            assert self._loop is not None
            if not self._loop.is_closed():
                raise ApiException("WRONG_EVENT_LOOP", "WRONG_EVENT_LOOP: this account object is used in another event loop that is still running. "
                                   "Make one account object per event loop. Nothing was sent.", grpc.StatusCode.FAILED_PRECONDITION)
            self._unclear.update(self._connecting)  # a connect that was cut off by the end of that loop
            self._connecting.clear()
            self._channel = self._stubs = None  # the earlier loop is gone (a second asyncio.run): a new channel in this one
            self._open_streams.clear()
            self._open_calls.clear()
            self._switching.clear()
        if self._channel is None:
            # Made here, not in __init__, so that it belongs to the event loop that uses it.
            self._loop = loop
            if self._secure:
                self._channel = grpc.aio.secure_channel(self._target, grpc.ssl_channel_credentials(), options=_CHANNEL_OPTIONS)
            else:
                self._channel = grpc.aio.insecure_channel(self._target, options=_CHANNEL_OPTIONS)
            self._stubs = _Stubs(self._channel)
            if not _grpc_is_alive():
                self._channel = self._stubs = None
                raise ApiException("GRPC_STOPPED", "GRPC_STOPPED: the background thread of the gRPC library has stopped, because an event loop was closed while calls "
                                   "were open. Restart the program. Nothing was sent.", grpc.StatusCode.FAILED_PRECONDITION)
        return self._stubs

    def _metadata(self, connection_id: str) -> tuple:
        return (("apikey", self.api_key), ("id", str(connection_id))) if connection_id else (("apikey", self.api_key),)

    async def _call(self, method: Any, request: Any, connection_id: str, timeout: Optional[float] = None) -> Any:
        if request is None:
            raise TypeError("the request is missing")
        await self._check(connection_id)
        try:
            limit = self.call_timeout if timeout is None else min(timeout, self.call_timeout)
            return _answered(await self._finish_call(method(request, metadata=self._metadata(connection_id), timeout=limit), limit))
        except TimeoutError as error:
            raise ApiException("DEADLINE_EXCEEDED", "gRPC did not end the call in time", grpc.StatusCode.DEADLINE_EXCEEDED, connection_id=str(connection_id)) from error
        except grpc.aio.AioRpcError as error:
            if reason_of(error.details() or "") == "TERMINAL_INSTANCE_NOT_FOUND" and connection_id not in self._unclear:
                self._forget(connection_id)
            raise
        except asyncio.CancelledError as error:
            # close() cancels open calls. That must not look as if the caller's own task had been cancelled.
            if self._closed and not _cancels():
                raise account_closed() from error
            raise

    async def _finish_call(self, call: Any, limit: float) -> Any:
        """Waits for the answer. When the caller stops, gRPC is told to end the call, and it may finish that first (normally some milliseconds).

        An abandoned call would deliver its last event to an event loop that may be closed by then. The background thread of gRPC dies of that,
        and the program hangs when it ends.
        """
        async def wait_for_it() -> Any:
            return await call

        waiting = asyncio.ensure_future(wait_for_it())
        self._open_calls.add(call)
        try:
            async with asyncio.timeout(limit + _GRACE):
                return await asyncio.shield(waiting)
        except (asyncio.CancelledError, TimeoutError) as error:
            stop: BaseException = error
            if not waiting.done():
                _end_call(call)
                try:
                    await asyncio.wait((waiting,), timeout=1.0)
                except asyncio.CancelledError as again:
                    stop = again
                waiting.cancel()
            try:
                await asyncio.sleep(0.02)
            except asyncio.CancelledError as again:
                stop = again
            raise stop
        finally:
            self._open_calls.discard(call)
            if waiting.done() and not waiting.cancelled():
                waiting.exception()  # seen: no "never retrieved" warning

    async def _once(self, method: Any, request: Any, connection_id: str, timeout: Optional[float] = None) -> Any:
        try:
            return await self._call(method, request, connection_id, timeout)
        except grpc.aio.AioRpcError as error:
            raise ApiException.from_rpc(error, connection_id=connection_id) from error

    async def _read(self, method: Any, request: Any, connection_id: str, timeout: Optional[float] = None) -> Any:
        attempt = 1
        until = None if timeout is None else time.monotonic() + seconds(timeout, "timeout")
        while True:
            try:
                return await self._call(method, request, connection_id, None if until is None else max(until - time.monotonic(), 0.1))
            except grpc.aio.AioRpcError as error:
                late = until is not None and time.monotonic() + 0.25 * attempt >= until
                if error.code() is not grpc.StatusCode.UNAVAILABLE or attempt >= _READ_TRIES or late:
                    raise ApiException.from_rpc(error, connection_id=connection_id) from error
            await asyncio.sleep(0.25 * attempt)
            attempt += 1

    async def _trade(self, operation: str, method: Any, copy: Any, request: Any, connection: str, timeout: Optional[float] = None) -> TradeCommand:
        copy.CopyFrom(request)  # the caller's request is never changed
        copy.client_request_id = request_id = _request_id(copy.client_request_id)
        limit = self.call_timeout if timeout is None else min(seconds(timeout, "timeout"), self.call_timeout)
        try:
            await self._check(connection)
        except ApiException as error:  # nothing was sent
            error.client_request_id = request_id
            raise
        if operation == "OrderSend" and _cancels():
            # The program asked this task to stop, and something swallowed it. A stopped program opens nothing new.
            raise asyncio.CancelledError("this task was asked to stop: no new order is sent")
        self._open()
        connection_id, order_type = str(connection), getattr(copy, "type", "")
        self._trades.setdefault((operation, request_id), {})[connection_id] = order_type
        if len(self._trades) > _REMEMBERED_TRADES:
            self._trades.popitem(last=False)
        call = method(copy, metadata=self._metadata(connection_id), timeout=limit)
        # From here on the request may be on its way. Whatever goes wrong, it is never sent again.
        try:
            command = _answered(await self._finish_call(call, limit))
        except grpc.aio.AioRpcError as error:
            if is_refusal(error):
                if reason_of(error.details() or "") == "TERMINAL_INSTANCE_NOT_FOUND" and connection_id not in self._unclear:
                    self._forget(connection_id)
                raise ApiException.from_rpc(error, request_id, connection_id) from error
            raise TradeOutcomeUnknown(operation, request_id, connection_id, error.code(), error) from error
        except asyncio.CancelledError as error:
            # A cancelled or timed out task. Not passed on as it is: the caller would lose the request id of a trade that may have happened.
            raise TradeOutcomeUnknown(operation, request_id, connection_id, grpc.StatusCode.CANCELLED, error) from error
        except Exception as error:
            raise TradeOutcomeUnknown(operation, request_id, connection_id, grpc.StatusCode.UNKNOWN, error) from error
        if not command.operation and command.state == pb.COMMAND_STATE_UNSPECIFIED:  # "OK" without a command proves nothing
            raise TradeOutcomeUnknown(operation, request_id, connection_id, grpc.StatusCode.UNKNOWN)
        return TradeCommand(command, connection_id, order_type)

    def _sent_on(self, operation: str, client_request_id: str) -> Dict[str, str]:
        """The connections on which this object sent a trade with this request id, and the order type."""
        return self._trades.get((operation, client_request_id), {})

    def _stream(self, name: str, request: Any, on_reconnect: Optional[ReconnectCallback], connection: str) -> EventStream:
        async def subscribe() -> Any:
            stubs = self._open()
            await self._check(connection)
            call = getattr(stubs.streams, name)(request, metadata=self._metadata(connection))
            self._open_streams.add(call)
            return call

        def leave(call: Any) -> None:
            self._open_streams.discard(call)
            call.cancel()

        return EventStream(_Feed(name, subscribe, leave, lambda: self._closed, on_reconnect, lambda: self._stream_silence_timeout))


def _end_call(call: Any) -> None:
    """Ends a call without abandoning what gRPC still has to deliver for it. (``cancel`` of a unary call does abandon it.)"""
    end = getattr(call, "_cancel", None)
    if end is not None:
        end("stopped by the caller")
    elif hasattr(call, "cancel"):
        call.cancel()


async def _last_events() -> None:
    """Lets gRPC deliver its last events before the caller may close the event loop, at most 1 second. Its background thread would die otherwise."""
    until = time.monotonic() + 1.0
    await asyncio.sleep(0.02)
    while time.monotonic() < until and any("_handle_status_once_received" in getattr(t.get_coro(), "__qualname__", "") for t in asyncio.all_tasks()):
        await asyncio.sleep(0.02)


_seen_alive = False


def _grpc_is_alive() -> bool:
    """False when the one thread that serves all asyncio calls of grpcio was there and is gone. Every call would then wait for ever."""
    global _seen_alive
    alive = any("_poll_wrapper" in thread.name for thread in threading.enumerate())
    _seen_alive = _seen_alive or alive
    return alive or not _seen_alive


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
    loop = asyncio.get_running_loop()
    answer: asyncio.Future = loop.create_future()
    until = time.monotonic() + limit

    def text(response: Any) -> str:
        parts: List[bytes] = []
        while part := response.read1(65536):
            parts.append(part)
            if time.monotonic() > until or sum(map(len, parts)) > 1_000_000:
                raise OSError("the answer is too slow or too large")
        return b"".join(parts).decode("utf-8", "replace")

    def send() -> Tuple[int, str]:
        request = urllib.request.Request(url, data=body, headers=headers, method=method)
        try:
            with urllib.request.build_opener(_NoRedirect).open(request, timeout=limit) as response:
                return response.status, text(response)
        except urllib.error.HTTPError as error:
            with error:
                return error.code, text(error)

    def run() -> None:
        try:
            result: Any = send()
        except (OSError, http.client.HTTPException):
            result = ApiException("UNAVAILABLE", "the service could not be reached", grpc.StatusCode.UNAVAILABLE)
        except Exception as error:
            result = error

        def give() -> None:
            if not answer.done():
                answer.set_exception(result) if isinstance(result, Exception) else answer.set_result(result)

        try:
            loop.call_soon_threadsafe(give)
        except RuntimeError:
            pass  # the loop is closed: nobody waits any more

    # A daemon thread: a server that never finishes its answer must not keep the program from ending.
    threading.Thread(target=run, daemon=True, name="CTrader sign-in").start()
    return await answer


def _keep_polling(error: ApiException) -> bool:
    if error.code.startswith("OAUTH_"):
        return error.code in ("OAUTH_PENDING", "OAUTH_RATE_LIMITED")
    return error.status_code is grpc.StatusCode.UNAVAILABLE or error.http_status in (429, 502, 503, 504)


def _text(values: Dict[str, Any], name: str) -> str:
    value = values.get(name)
    return value if isinstance(value, str) else ""


async def _finish(work: Callable[[], Coroutine[Any, Any, Any]]) -> Any:
    """Finishes the work also when the calling task is cancelled, and lets the cancel go on afterwards. The work has its own time limit.

    A second Ctrl+C makes asyncio.run cancel every task, this work too. It is then started once more: closing a connection twice does no harm.
    """
    cancelled = False
    for _ in range(3):
        task = asyncio.ensure_future(work())
        while not task.done():
            try:
                await asyncio.wait((task,))
            except asyncio.CancelledError:
                cancelled = True
        if not task.cancelled():
            break
    if cancelled or task.cancelled():
        if not task.cancelled():
            task.exception()  # seen: no "never retrieved" warning
        raise asyncio.CancelledError()
    return task.result()


def _cancels() -> int:
    """How often this task was asked to stop."""
    cancelling = getattr(asyncio.current_task(), "cancelling", None)
    return cancelling() if cancelling else 0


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


def _canonical(connection_id: str) -> str:
    """The spelling the service uses: lower case, with dashes. Two spellings of one id must not look like two connections."""
    return str(uuid.UUID(connection_id)) if _GUID.fullmatch(connection_id) else connection_id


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
