"""An in-process fake of the CTrader service. No test talks to the network."""
import asyncio
import os
import sys
import time

import grpc

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if not os.environ.get("MRPC_TEST_INSTALLED"):
    sys.path.insert(0, os.path.join(ROOT, "package"))
sys.path.insert(0, os.path.join(ROOT, "examples"))

from MetaRpcCTrader import ctrader_pb2 as pb, ctrader_pb2_grpc as rpc  # noqa: E402

CONNECTION_ID = "0f8fad5b-d9cb-469f-a165-70867728950e"


class State:
    """What the fake service saw and how it should answer."""

    def __init__(self):
        self.calls = {}               # calls per method
        self.metadata = {}            # metadata of the last call per method
        self.requests = {}            # last request per method
        self.fail_reads = 0
        self.fail_streams = 0
        self.fail_all = None          # status for every call that is not a read
        self.trade_failure = None
        self.trade_detail = ""
        self.trade_delay = 0.0
        self.trade_garbage = False
        self.trade_empty = False
        self.peers = set()
        self.trade_state = pb.SUBMITTED
        self.command_state = pb.COMPLETED
        self.command_missing = 0
        self.started = asyncio.Event()
        self.accounts = {}            # account of every connection id
        self.connect_failure = None   # (status, detail) for the next Connect
        self.trial_ids = False        # the service chooses the ids, like for a trial
        self.symbols_delay = 0.0
        self.no_symbols = False
        self.instruments = None
        self.command_states = []      # what GetCommand answers one after another, before command_state
        self.command_failures = []    # (status, detail) GetCommand fails with first
        self.command_position = ""
        self.close_failures = []      # (status, detail) or None for every PositionClose
        self.opened = None            # positions that are added once an order was sent
        self.stream_failures = []     # (status, detail) streams fail with first
        self.silent_streams = 0
        self.no_eurusd = False        # the account has no EURUSD position at first
        self.netting = None           # (side, size) of the one EURUSD position of an account that nets positions
        self.read_failures = []       # (status, detail) OpenedOrders fails with first
        self.read_delay = 0.0
        self.disconnect_failures = {} # connection id -> (status, detail)
        self.disconnect_delay = 0.0
        self.strict = False           # Disconnect knows which connections are open
        self.open = set()
        self.connect_delay = 0.0
        self.connect_cancelled = 0
        self.late_open = None         # seconds after a lost Connect until the connection is there (None: never)
        self.burst = 0
        self.ticking = False          # endless prices with the time they were made

    def count(self, method):
        return self.calls.get(method, 0)

    async def saw(self, method, request, context):
        self.calls[method] = self.count(method) + 1
        self.requests[method] = request
        self.peers.add(context.peer())
        self.metadata[method] = {k: v for k, v in context.invocation_metadata()}
        if self.fail_all is not None:
            await context.abort(self.fail_all, "SERVICE_STARTING: wait")

    async def read_fails(self, context):
        if self.fail_reads > 0:
            self.fail_reads -= 1
            await context.abort(grpc.StatusCode.UNAVAILABLE, "SERVICE_STARTING: wait")


class Auth(rpc.AuthenticationServicer):
    def __init__(self, state):
        self.state = state

    async def Authenticate(self, request, context):
        await self.state.saw("Authenticate", request, context)
        return pb.AuthenticationReply(grant_id="grant-1", accounts=[pb.ProviderAccount(account_id="42", account_number="1001", currency="USD")])


class Connection(rpc.ConnectionServicer):
    def __init__(self, state):
        self.state = state

    async def Connect(self, request, context):
        await self.state.saw("Connect", request, context)
        if request.grant_id != "grant-1":
            await context.abort(grpc.StatusCode.NOT_FOUND, "GRANT_NOT_FOUND: sign in again")
        sent = self.state.metadata["Connect"].get("id", "")
        id = "trial-%d" % self.state.count("Connect") if self.state.trial_ids else sent or CONNECTION_ID
        try:
            await asyncio.sleep(self.state.connect_delay)
        except asyncio.CancelledError:
            self.state.connect_cancelled += 1
            raise
        self.state.accounts[id] = request.account_id
        if self.state.connect_failure is None:
            self.state.open.add(id)
        elif self.state.late_open is not None:
            asyncio.get_running_loop().call_later(self.state.late_open, self.state.open.add, id)
        if self.state.connect_failure is not None:
            (status, detail), self.state.connect_failure = self.state.connect_failure, None
            await context.abort(status, detail)
        return pb.ConnectionReply(data=pb.ConnectionData(id=id, account_id=request.account_id, environment="demo"))

    async def ConnectByToken(self, request, context):
        await self.state.saw("ConnectByToken", request, context)
        return pb.ConnectionReply(data=pb.ConnectionData(id=CONNECTION_ID))

    async def Reconnect(self, request, context):
        await self.state.saw("Reconnect", request, context)
        return pb.ReconnectReply(data=pb.ReconnectData(id=CONNECTION_ID, link_was_recreated=request.force_reconnection))

    async def Disconnect(self, request, context):
        await self.state.saw("Disconnect", request, context)
        asked = {k: v for k, v in context.invocation_metadata()}.get("id")
        self.state.disconnected = getattr(self.state, "disconnected", []) + [asked]
        await asyncio.sleep(self.state.disconnect_delay)
        failure = self.state.disconnect_failures.get(asked)
        if failure:
            await context.abort(*failure)
        if self.state.strict and asked not in self.state.open:
            await context.abort(grpc.StatusCode.NOT_FOUND, "TERMINAL_INSTANCE_NOT_FOUND: not found")
        self.state.open.discard(asked)
        return pb.Empty()


class Account(rpc.AccountHelperServicer):
    def __init__(self, state):
        self.state = state

    async def AccountSummary(self, request, context):
        await self.state.saw("AccountSummary", request, context)
        return pb.AccountSummaryReply(currency="USD", balance=pb.DecimalValue(value="10000.12345678"))

    async def OpenedOrders(self, request, context):
        await self.state.saw("OpenedOrders", request, context)
        await asyncio.sleep(self.state.read_delay)
        if self.state.read_failures:
            await context.abort(*self.state.read_failures.pop(0))
        if self.state.netting is not None:
            side, size = self.state.netting
            return pb.Snapshot(positions=[pb.Position(id="net", symbol_id="7", side=side, quantity=pb.DecimalValue(value=str(size)), price=pb.DecimalValue(value="1.1"))] if size else [])
        positions = [pb.Position(id="p1", symbol_id="7", quantity=pb.DecimalValue(value="1000.50")), pb.Position(id="p2", symbol_id="8", quantity=pb.DecimalValue(value="7"))]
        if self.state.no_eurusd:
            positions = positions[1:]
        if self.state.count("OrderSend"):
            positions += [pb.Position(id="p9", symbol_id="7", side="buy", quantity=pb.DecimalValue(value="1000"), price=pb.DecimalValue(value="1.10001"))] if self.state.opened is None else self.state.opened
        if self.state.count("PositionClose"):
            closed = self.state.requests["PositionClose"].position_id
            positions = [p for p in positions if p.id != closed or closed != "p9"]
        return pb.Snapshot(positions=positions)

    async def History(self, request, context):
        await self.state.saw("History", request, context)
        return pb.HistoryReply(deals=[pb.Deal(id="d1")])

    async def BalanceOperations(self, request, context):
        await self.state.saw("BalanceOperations", request, context)
        return pb.BalanceOperationsReply(operations=[pb.BalanceOperation(id="b1", amount=pb.DecimalValue(value="-5.10"))])

    async def Journal(self, request, context):
        await self.state.saw("Journal", request, context)
        return pb.JournalReply(entries=[pb.JournalEntry(kind="connection")])


class Market(rpc.MarketInfoServicer):
    def __init__(self, state):
        self.state = state

    async def Symbols(self, request, context):
        await self.state.saw("Symbols", request, context)
        await self.state.read_fails(context)
        await asyncio.sleep(self.state.symbols_delay)
        if self.state.no_symbols:
            return pb.InstrumentsReply()
        if self.state.instruments is not None:
            return pb.InstrumentsReply(instruments=[pb.Instrument(id=i, name=n) for i, n in self.state.instruments])
        if self.state.accounts.get(self.state.metadata["Symbols"].get("id")) == "43":  # another account: other ids
            return pb.InstrumentsReply(instruments=[pb.Instrument(id="41", name="EURUSD"), pb.Instrument(id="7", name="XAUUSD")])
        return pb.InstrumentsReply(instruments=[pb.Instrument(id="7", name="EURUSD", digits=5, min_quantity=pb.DecimalValue(value="1000"))])

    async def SymbolInfo(self, request, context):
        await self.state.saw("SymbolInfo", request, context)
        return pb.Instrument(id=request.symbol_id)

    async def Quote(self, request, context):
        await self.state.saw("Quote", request, context)
        return pb.Quote(symbol_id=request.symbol_id, bid=pb.DecimalValue(value="1.10001"))

    async def RequiredMargin(self, request, context):
        await self.state.saw("RequiredMargin", request, context)
        return pb.RequiredMarginReply(currency="USD", margin=pb.DecimalValue(value="33.30"))


class Trading(rpc.TradingHelperServicer):
    def __init__(self, state):
        self.state = state

    async def _trade(self, operation, request, context):
        s = self.state
        s.calls[operation] = s.count(operation) + 1
        s.requests[operation] = request
        s.metadata[operation] = {k: v for k, v in context.invocation_metadata()}
        s.started.set()
        if s.trade_delay:
            await asyncio.sleep(s.trade_delay)
        if operation == "PositionClose" and s.close_failures:
            failure = s.close_failures.pop(0)
            if failure is not None:
                await context.abort(*failure)
        if s.trade_failure is not None:
            await context.abort(s.trade_failure, s.trade_detail)
        if s.trade_empty:
            return pb.Command()
        if s.netting is not None and operation == "OrderSend" and s.trade_state in (pb.SUBMITTED, pb.COMPLETED):
            signed = (1 if s.netting[0] == "buy" else -1) * s.netting[1] + (1 if request.side == "buy" else -1) * int(request.quantity.value)
            s.netting = ("buy" if signed > 0 else "sell", abs(signed))
            return pb.Command(client_request_id=request.client_request_id, operation=operation, state=pb.COMPLETED, position_id="net")
        return pb.Command(client_request_id=request.client_request_id, operation=operation, state=s.trade_state, order_id="o9",
                          position_id="p9" if s.trade_state == pb.COMPLETED and s.opened is None else "")

    async def OrderSend(self, request, context):
        return await self._trade("OrderSend", request, context)

    async def OrderCancel(self, request, context):
        return await self._trade("OrderCancel", request, context)

    async def OrderModify(self, request, context):
        return await self._trade("OrderModify", request, context)

    async def PositionClose(self, request, context):
        return await self._trade("PositionClose", request, context)

    async def PositionModify(self, request, context):
        return await self._trade("PositionModify", request, context)

    async def GetCommand(self, request, context):
        await self.state.saw("GetCommand", request, context)
        if self.state.command_missing > 0:
            self.state.command_missing -= 1
            await context.abort(grpc.StatusCode.NOT_FOUND, "Command not found.")
        s = self.state
        if s.command_failures:
            await context.abort(*s.command_failures.pop(0))
        state = s.command_states.pop(0) if s.command_states else s.command_state
        return pb.Command(client_request_id=request.client_request_id, operation=request.operation, state=state, order_id="o9", position_id=s.command_position)


class History(rpc.QuoteHistoryServicer):
    def __init__(self, state):
        self.state = state

    async def Bars(self, request, context):
        await self.state.saw("Bars", request, context)
        return pb.BarsReply(bars=[pb.Bar(timestamp_ms=1)])


class Streams(rpc.SubscriptionServiceServicer):
    def __init__(self, state):
        self.state = state

    async def OnQuotes(self, request, context):
        await self.state.saw("OnQuotes", request, context)
        if self.state.stream_failures:
            await context.abort(*self.state.stream_failures.pop(0))
        yield pb.StreamEvent(sequence=1, kind="quote", quote=pb.Quote(symbol_id=request.symbol_ids[0]))
        while self.state.ticking:
            for symbol in request.symbol_ids:
                yield pb.StreamEvent(sequence=1, kind="quote", quote=pb.Quote(symbol_id=symbol, timestamp_ms=int(time.time() * 1000)))
            await asyncio.sleep(0.02)
        for n in range(self.state.burst):
            for symbol in request.symbol_ids:
                yield pb.StreamEvent(sequence=n + 2, kind="quote", quote=pb.Quote(symbol_id=symbol, timestamp_ms=n))
        if self.state.burst:
            await asyncio.sleep(60)
        if self.state.silent_streams > 0:
            self.state.silent_streams -= 1
            await asyncio.sleep(60)
        if request.symbol_ids[0] == "quiet":
            await asyncio.sleep(60)
        if self.state.fail_streams > 0:
            self.state.fail_streams -= 1
            await context.abort(grpc.StatusCode.UNAVAILABLE, "SERVICE_STARTING: wait")

    async def OnTrade(self, request, context):
        await self.state.saw("OnTrade", request, context)
        await context.abort(grpc.StatusCode.PERMISSION_DENIED, "INSUFFICIENT_FUNDS: top up")
        yield pb.StreamEvent()

    async def OnAccount(self, request, context):
        await self.state.saw("OnAccount", request, context)
        sequence = 0
        while True:
            sequence += 1
            yield pb.StreamEvent(sequence=sequence, kind="account")
            await asyncio.sleep(0.01)


class Capabilities(rpc.CapabilitiesServicer):
    def __init__(self, state):
        self.state = state

    async def GetCapabilities(self, request, context):
        await self.state.saw("GetCapabilities", request, context)
        return pb.CapabilitiesReply(provider="fake")


class Garbage(grpc.aio.ServerInterceptor):
    """Answers OrderSend with bytes nobody can read."""

    def __init__(self, state):
        self.state = state

    async def intercept_service(self, continuation, details):
        handler = await continuation(details)
        if self.state.trade_garbage and details.method.endswith("/OrderSend"):
            return grpc.unary_unary_rpc_method_handler(handler.unary_unary, handler.request_deserializer, lambda _: b"\xff\xff\xff")
        return handler


async def start(state):
    """Starts the fake service and returns (server, address)."""
    server = grpc.aio.server(interceptors=[Garbage(state)], options=[("grpc.so_reuseport", 0)])
    rpc.add_AuthenticationServicer_to_server(Auth(state), server)
    rpc.add_ConnectionServicer_to_server(Connection(state), server)
    rpc.add_AccountHelperServicer_to_server(Account(state), server)
    rpc.add_MarketInfoServicer_to_server(Market(state), server)
    rpc.add_TradingHelperServicer_to_server(Trading(state), server)
    rpc.add_QuoteHistoryServicer_to_server(History(state), server)
    rpc.add_SubscriptionServiceServicer_to_server(Streams(state), server)
    rpc.add_CapabilitiesServicer_to_server(Capabilities(state), server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    return server, f"http://127.0.0.1:{port}"
