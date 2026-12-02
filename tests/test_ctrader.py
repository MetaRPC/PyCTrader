"""Tests against an in-process fake service. Run: python -m unittest discover -s tests -v"""
import asyncio
import contextlib
import copy
import gc
import io
import json
import os
import pickle
import signal
import subprocess
import sys
import threading
import time
import types
import unittest
from decimal import Decimal
from unittest import mock
import http.server

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import grpc  # noqa: E402

import fake  # noqa: E402
import raw_http2 as raw  # noqa: E402
from MetaRpcCTrader import (  # noqa: E402
    CTraderSignIn,
    ALL, ApiException, TradeOutcomeUnknown, CTraderAccount, CTraderService, CTraderSugar, dec, to_decimal, ctrader_pb2 as pb)
from MetaRpcCTrader.helpers import ctrader_account as account_module  # noqa: E402
from MetaRpcCTrader.helpers.errors import reason_of  # noqa: E402
from MetaRpcCTrader.helpers import stream as stream_module  # noqa: E402
from MetaRpcCTrader.helpers.stream import EventStream, _Feed  # noqa: E402

GUID = "0f8fad5b-d9cb-469f-a165-708677289511"
LOST = (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED, grpc.StatusCode.UNKNOWN, grpc.StatusCode.INTERNAL, grpc.StatusCode.CANCELLED)


def trades(account):
    """The five trading calls."""
    return {
        "OrderSend": lambda: account.order_send(pb.PlaceOrderRequest(symbol_id="7", side="buy", type="market", quantity=dec(1))),
        "OrderCancel": lambda: account.order_cancel(pb.CancelOrderRequest(order_id="o1")),
        "OrderModify": lambda: account.order_modify(pb.ModifyOrderRequest(order_id="o1")),
        "PositionClose": lambda: account.position_close(pb.ClosePositionRequest(position_id="p1", quantity=dec(1))),
        "PositionModify": lambda: account.position_modify(pb.ModifyPositionRequest(position_id="p1", stop_loss=pb.ProtectionChange(value=dec(1)))),
    }


class FakeServiceTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.state = fake.State()
        self.server, self.address = await fake.start(self.state)
        self.account = CTraderAccount("key-1", self.address)
        self.service = CTraderService(self.account)
        self.sugar = CTraderSugar(self.service)

    async def asyncTearDown(self):
        await self.account.close()
        await self.server.stop(None)
        await asyncio.sleep(0.05)  # gRPC delivers its last events before this loop closes

    async def sign_in(self):
        await self.account.authenticate_with_tokens("access", "refresh")
        await self.account.connect(self.account.accounts[0].account_id)

    async def refused(self, awaitable, kind=ApiException):
        with self.assertRaises(kind) as caught:
            await awaitable
        return caught.exception


class SignInTests(FakeServiceTest):
    async def test_sign_in_sends_the_key_without_an_id_and_connect_sets_the_id(self):
        await self.sign_in()
        self.assertEqual("key-1", self.state.metadata["Authenticate"]["apikey"])
        self.assertNotIn("id", self.state.metadata["Authenticate"])
        self.assertEqual(self.account.id, self.state.metadata["Connect"]["id"])
        sent = self.state.requests["Authenticate"]
        self.assertEqual(("access", "refresh"), (sent.access_token, sent.refresh_token))
        self.assertEqual("grant-1", self.account.grant_id)
        self.assertEqual(Decimal("10000.12345678"), await self.service.balance())
        self.assertIsNone(await self.service.equity())
        self.assertEqual(self.account.id, self.state.metadata["AccountSummary"]["id"])
        self.assertEqual("key-1", self.state.metadata["AccountSummary"]["apikey"])

    async def test_an_id_of_the_caller_is_sent_on_connect_but_never_on_authenticate(self):
        async with CTraderAccount("key-1", self.address, GUID) as account:
            await account.authenticate(pb.AuthenticationRequest())
            await account.connect("42")
        self.assertNotIn("id", self.state.metadata["Authenticate"])
        self.assertEqual(GUID, self.state.metadata["Connect"]["id"])

    async def test_a_refused_connect_keeps_the_reason_and_is_not_retried(self):
        e = await self.refused(self.account.connect("42", "wrong"))
        self.assertEqual(("GRANT_NOT_FOUND", grpc.StatusCode.NOT_FOUND), (e.code, e.status_code))
        self.assertEqual("GRANT_NOT_FOUND: sign in again", e.message)
        self.assertEqual(1, self.state.count("Connect"))
        self.assertEqual(("", ""), (self.account.id, self.account.grant_id))

    async def test_a_second_connect_does_not_send_the_id_of_the_first(self):
        await self.sign_in()
        first = self.account.id
        self.assertRegex(first, "^[0-9a-f]{8}-[0-9a-f-]{27}$")
        await self.account.connect("43")
        self.assertEqual(2, self.state.count("Connect"))
        self.assertNotIn(self.state.metadata["Connect"]["id"], ("", first))
        self.assertEqual((first, self.account.id), self.account.connection_ids)
        async with CTraderAccount("key-1", self.address, GUID) as account:
            for _ in range(2):
                await account.connect("42", "grant-1")
                self.assertEqual(GUID, self.state.metadata["Connect"]["id"])
            self.assertEqual((GUID,), account.connection_ids)

    async def test_a_lost_connect_is_repeated_with_the_same_id(self):
        await self.account.authenticate(pb.AuthenticationRequest())
        self.state.connect_failure = grpc.StatusCode.UNAVAILABLE, ""
        e = await self.refused(self.account.connect("42"))
        first = self.state.metadata["Connect"]["id"]
        self.assertEqual((first, (first,), ""), (e.connection_id, self.account.connection_ids, self.account.id))
        await self.account.connect("43")  # another account: another id
        other = self.state.metadata["Connect"]["id"]
        self.assertNotEqual(first, other)
        await self.account.connect("42")
        self.assertEqual((first, first), (self.state.metadata["Connect"]["id"], self.account.id))
        await self.account.connect("42")  # nothing was lost this time: a new id
        self.assertNotEqual(first, self.account.id)
        self.assertEqual({first, other, self.account.id}, set(self.account.connection_ids))

    async def test_a_cancelled_connect_is_repeated_with_the_same_id(self):
        await self.account.authenticate(pb.AuthenticationRequest())
        task = asyncio.ensure_future(self.account.connect("42"))
        await asyncio.sleep(0)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        [lost] = self.account.connection_ids
        await self.account.connect("42")
        self.assertEqual(lost, self.account.id)

    async def test_a_connect_the_network_failed_is_not_a_refusal(self):
        answers = {"reset 11": raw.reset(11), "reset 12": raw.reset(12), "page 401": raw.page(401), "page 403": raw.page(403), "page 404": raw.page(404), "page 502": raw.page(502),
                   "goaway": raw.goaway(11), "no trailers": raw.no_trailers(), "huge answer": raw.huge_answer()}
        for name, answer in answers.items():
            with self.subTest(answer=name):
                async with raw.Server(answer) as server, CTraderAccount("k", server.address, call_timeout=2.0) as account:
                    e = await self.refused(account.connect("42", "grant-1"))
                    self.assertEqual(((e.connection_id,), False), (account.connection_ids, e.from_server))
                    again = await self.refused(account.connect("42", "grant-1"))
                    self.assertEqual((e.connection_id, (e.connection_id,)), (again.connection_id, account.connection_ids))
        async with raw.Server(raw.grpc_status(8, "SESSION_LIMIT_REACHED: too many")) as server, CTraderAccount("k", server.address) as account:
            self.assertTrue((await self.refused(account.connect("42", "grant-1"))).from_server)
            self.assertEqual((), account.connection_ids)

    async def test_an_id_or_key_that_cannot_be_sent_is_refused(self):
        for bad in (GUID + "\n", " " + GUID, "a\rb", "\u00e4", 5):
            for call in (self.account.account_summary, self.account.disconnect, self.service.balance):
                with self.assertRaises(ValueError):
                    call(connection_id=bad)
            with self.assertRaises(ValueError):
                self.account.on_quotes(["7"], connection_id=bad)
        with self.assertRaises(ValueError):
            CTraderAccount("key with\nbreak")
        lost = TradeOutcomeUnknown("OrderSend", "request-1", GUID + "\n", grpc.StatusCode.UNAVAILABLE)
        await self.refused(self.service.resolve_outcome(lost), ValueError)
        for call in (self.account.history, self.account.bars, self.account.required_margin):
            await self.refused(call(None), TypeError)
        self.assertEqual({}, self.state.calls)

    async def test_a_refused_connect_leaves_no_connection_behind(self):
        self.state.connect_failure = grpc.StatusCode.RESOURCE_EXHAUSTED, "SESSION_LIMIT_REACHED: too many"
        self.assertEqual("SESSION_LIMIT_REACHED", (await self.refused(self.account.connect("42", "grant-1"))).code)
        self.assertEqual((), self.account.connection_ids)

    async def test_a_trial_uses_the_id_the_service_chose(self):
        self.state.trial_ids = True
        await self.sign_in()
        self.assertEqual(("trial-1", ("trial-1",)), (self.account.id, self.account.connection_ids))

    async def test_disconnect_takes_any_connection(self):
        await self.sign_in()
        first = self.account.id
        await self.account.connect("43")
        await self.account.disconnect(connection_id=first)
        self.assertEqual(first, self.state.metadata["Disconnect"]["id"])
        self.assertEqual((self.account.id,), self.account.connection_ids)
        await self.account.disconnect()
        self.assertEqual((self.account.id, ()), (self.state.metadata["Disconnect"]["id"], self.account.connection_ids))

    async def test_is_trial(self):
        with mock.patch.dict(os.environ, {"MRPC_API_KEY": ""}):
            self.assertEqual((True, False), (CTraderAccount().is_trial, self.account.is_trial))

    async def test_plain_http_is_for_this_computer_only(self):
        for good in ("http://localhost:1", "http://127.0.0.1:1", "http://[::1]:1", "http://localhost"):
            self.assertFalse(account_module._parse_server(good)[0])
        for bad in ("http://ct.mrpc.pro", "http://example.com:50051", "http://127.0.0.1.example.com:1", "http://127.0.0.1@example.com:1"):
            with self.assertRaises(ValueError):
                CTraderAccount("k", bad)

    async def test_every_account_object_has_its_own_connection(self):
        async with CTraderAccount("key-2", self.address) as other:
            await asyncio.gather(self.account.symbols(), other.symbols(), self.account.symbols(), other.symbols())
        self.assertEqual(2, len(self.state.peers))

    async def test_sign_in_and_connection_calls_are_sent_once(self):
        self.state.fail_all = grpc.StatusCode.UNAVAILABLE
        calls = {
            "Authenticate": self.account.authenticate(pb.AuthenticationRequest()), "Connect": self.account.connect("42"),
            "Reconnect": self.account.reconnect(force=True), "Disconnect": self.account.disconnect()}
        for name, call in calls.items():
            self.assertEqual("SERVICE_STARTING", (await self.refused(call)).code)
            self.assertEqual(1, self.state.count(name), name)

    async def test_a_blank_key_never_reaches_the_service(self):
        with mock.patch.dict(os.environ, {"MRPC_API_KEY": " "}):
            account = CTraderAccount("  ")
            self.assertEqual(("TRIAL", "ct.mrpc.pro:443"), (account.api_key, account.grpc_server))
        with mock.patch.dict(os.environ, {"MRPC_API_KEY": "from-env"}):
            self.assertEqual("from-env", CTraderAccount().api_key)
            self.assertEqual("mine", CTraderAccount("mine").api_key)
        with self.assertRaises(ValueError):
            CTraderAccount("k", None, "not-a-guid")

    async def test_the_server_address_is_checked(self):
        for given, expected in (("h:1", (True, "h:1")), ("https://h", (True, "h:443")), ("http://127.0.0.1:5/", (False, "127.0.0.1:5")), ("h", (True, "h:443"))):
            self.assertEqual(expected, account_module._parse_server(given))
        for bad in ("https://", "h/path", "user@h:1"):
            with self.assertRaises(ValueError):
                CTraderAccount("k", bad)

    async def test_a_closed_account_is_not_opened_again(self):
        await self.account.close()
        for call in (self.account.symbols(), self.account.connect("42"), self.account.disconnect(), self.sugar.close("p1"), trades(self.account)["OrderSend"]()):
            self.assertEqual("ACCOUNT_CLOSED", (await self.refused(call)).code)


class ReadTests(FakeServiceTest):
    async def test_reads_are_retried_twice_at_most(self):
        self.state.fail_reads = 2
        self.assertEqual(1, len((await self.account.symbols()).instruments))
        self.assertEqual(3, self.state.count("Symbols"))
        self.state.fail_reads, self.state.calls = 5, {}
        e = await self.refused(self.account.symbols())
        self.assertEqual(("SERVICE_STARTING", 3), (e.code, self.state.count("Symbols")))

    async def test_a_read_is_retried_on_unavailable_only(self):
        for status in (grpc.StatusCode.INTERNAL, grpc.StatusCode.UNKNOWN, grpc.StatusCode.DEADLINE_EXCEEDED, grpc.StatusCode.RESOURCE_EXHAUSTED):
            self.state.fail_all, self.state.calls = status, {}
            self.assertEqual(status, (await self.refused(self.account.symbols())).status_code)
            self.assertEqual(1, self.state.count("Symbols"))

    async def test_every_read_reaches_its_method(self):
        a = self.account
        self.assertEqual(fake.CONNECTION_ID, (await a.connect_by_token()).data.id)
        self.assertTrue((await a.reconnect(force=True)).data.link_was_recreated)
        self.assertEqual("fake", (await a.get_capabilities()).provider)
        self.assertEqual("d1", (await a.history(pb.HistoryRequest(from_ms=1, to_ms=2))).deals[0].id)
        self.assertEqual(Decimal("-5.1"), to_decimal((await a.balance_operations(pb.HistoryRequest())).operations[0].amount))
        self.assertEqual("connection", (await a.journal()).entries[0].kind)
        self.assertEqual("7", (await a.symbol_info("7")).id)
        self.assertEqual("USD", (await a.required_margin(pb.RequiredMarginRequest(symbol_id="7", side="buy", quantity=dec(1)))).currency)
        self.assertEqual(1, (await a.bars(pb.BarsRequest(symbol_id="7", period="M1"))).bars[0].timestamp_ms)
        await a.disconnect()
        self.assertEqual(1, self.state.count("Disconnect"))

    async def test_a_missing_price_is_none_and_symbols_are_read_once(self):
        self.assertEqual((Decimal("1.10001"), None), tuple(await self.service.quote("eurusd")))
        await self.service.quote("7")
        self.assertEqual(1, self.state.count("Symbols"))

    async def test_positions_can_be_filtered_by_symbol(self):
        self.assertEqual(2, len(await self.service.positions()))
        self.assertEqual(["p1"], [p.id for p in await self.service.positions("EURUSD")])
        self.assertEqual("SYMBOL_NOT_FOUND", (await self.refused(self.service.positions("NOPE"))).code)


class TradeTests(FakeServiceTest):
    async def test_a_trade_that_lost_its_answer_is_never_sent_again(self):
        for status in LOST:
            with self.subTest(status=status.name):
                self.state.trade_failure, self.state.calls = status, {}
                e = await self.refused(self.sugar.buy_market("EURUSD", 1000), TradeOutcomeUnknown)
                self.assertEqual(1, self.state.count("OrderSend"))
                self.assertEqual(("OrderSend", "TRADE_OUTCOME_UNKNOWN", status), (e.operation, e.code, e.status_code))
                self.assertIsInstance(e.cause, grpc.aio.AioRpcError)
                self.assertEqual(self.state.requests["OrderSend"].client_request_id, e.client_request_id)
                self.assertRegex(e.client_request_id, "^[0-9a-f]{32}$")
                command = await self.service.resolve_outcome(e, 2, poll_interval=0.01)
                self.assertEqual((pb.COMPLETED, e.client_request_id, "OrderSend"), (command.state, command.client_request_id, command.operation))
                self.assertEqual(1, self.state.count("OrderSend"))

    async def test_none_of_the_five_trading_calls_is_ever_sent_again(self):
        for name, send in trades(self.account).items():
            for status in LOST:
                with self.subTest(call=name, status=status.name):
                    self.state.trade_failure, self.state.calls = status, {}
                    e = await self.refused(send(), TradeOutcomeUnknown)
                    self.assertEqual(name, e.operation)
                    self.assertEqual({name: 1}, self.state.calls)

    async def test_a_trade_that_timed_out_is_never_sent_again(self):
        self.account.call_timeout, self.state.trade_delay = 0.3, 1.5
        e = await self.refused(trades(self.account)["OrderSend"](), TradeOutcomeUnknown)
        self.assertEqual((grpc.StatusCode.DEADLINE_EXCEEDED, 1), (e.status_code, self.state.count("OrderSend")))

    async def test_a_cancelled_trade_keeps_its_request_id(self):
        self.state.trade_delay = 5
        task = asyncio.ensure_future(trades(self.account)["OrderSend"]())
        await asyncio.wait_for(self.state.started.wait(), 30)
        task.cancel()
        e = await self.refused(task, TradeOutcomeUnknown)
        self.assertEqual(self.state.requests["OrderSend"].client_request_id, e.client_request_id)
        self.assertEqual((grpc.StatusCode.CANCELLED, 1), (e.status_code, self.state.count("OrderSend")))

    async def test_wait_for_around_a_trade_keeps_its_request_id(self):
        self.state.trade_delay = 5
        e = await self.refused(asyncio.wait_for(trades(self.account)["OrderModify"](), 2), TradeOutcomeUnknown)
        self.assertEqual(self.state.requests["OrderModify"].client_request_id, e.client_request_id)
        self.assertEqual(1, self.state.count("OrderModify"))

    async def test_a_stopped_call_lets_grpc_finish_first(self):
        """Nothing of gRPC may be left when the stop goes on: the event loop may be closed right after it."""
        ended, real = [], account_module._end_call

        def end(call):
            ended.append(call)
            real(call)
        self.state.trade_delay = self.state.read_delay = 30
        with mock.patch.object(account_module, "_end_call", end):
            for operation, send in (("OrderSend", lambda a: trades(a)["OrderSend"]()), ("OpenedOrders", lambda a: a.opened_orders())):
                for how in ("stop", "close"):
                    with self.subTest(operation=operation, how=how):
                        self.state.calls, ended[:] = {}, []
                        account = CTraderAccount("k", self.address)
                        task = asyncio.ensure_future(send(account))
                        while not self.state.count(operation):
                            await asyncio.sleep(0.01)
                        if how == "stop":
                            task.cancel()
                        else:
                            await account.close()
                        await asyncio.wait((task,), timeout=30)
                        self.assertTrue(task.done())
                        [call] = ended
                        left = [t for t in asyncio.all_tasks() if "wait_for_it" in repr(t.get_coro()) or "UnaryUnaryCall._invoke" in repr(t.get_coro())]
                        self.assertEqual((True, set(), []), (call.done(), account._open_calls, left))
                        self.assertTrue(task.cancelled() or task.exception() is not None)
                        await account.close()

    async def test_no_call_waits_for_ever_when_grpc_itself_stops(self):
        class Never:
            def __await__(self):
                return asyncio.get_running_loop().create_future().__await__()
        self.account.call_timeout = 0.2
        stubs = self.account._open()
        with mock.patch.object(account_module, "_GRACE", 0.2):
            with mock.patch.object(stubs.trading, "OrderSend", lambda *a, **k: Never()), mock.patch.object(stubs.account, "AccountSummary", lambda *a, **k: Never()):
                e = await self.refused(asyncio.wait_for(trades(self.account)["OrderSend"](), 30), TradeOutcomeUnknown)
                self.assertEqual((False, 32), (e.stopped, len(e.client_request_id)))
                self.assertEqual("DEADLINE_EXCEEDED", (await self.refused(asyncio.wait_for(self.account.account_summary(), 30))).code)

    async def test_a_trade_is_not_sent_again_when_the_server_goes_away(self):
        self.state.trade_delay = 5
        task = asyncio.ensure_future(trades(self.account)["PositionClose"]())
        await asyncio.wait_for(self.state.started.wait(), 30)
        await self.server.stop(None)
        await self.refused(task, TradeOutcomeUnknown)
        self.assertEqual(1, self.state.count("PositionClose"))

    async def test_an_unreadable_answer_is_an_unknown_outcome(self):
        self.state.trade_garbage = True
        await self.refused(trades(self.account)["OrderSend"](), TradeOutcomeUnknown)
        self.assertEqual(1, self.state.count("OrderSend"))

    async def test_an_empty_answer_is_an_unknown_outcome(self):
        self.state.trade_empty = True
        for name, send in trades(self.account).items():
            self.assertEqual(name, (await self.refused(send(), TradeOutcomeUnknown)).operation)
            self.assertEqual(1, self.state.count(name))

    async def test_a_trade_cut_by_close_keeps_its_request_id(self):
        self.state.trade_delay = 5
        task = asyncio.ensure_future(trades(self.account)["OrderSend"]())
        await asyncio.wait_for(self.state.started.wait(), 30)
        await self.account.close()
        e = await self.refused(task, TradeOutcomeUnknown)
        self.assertEqual(self.state.requests["OrderSend"].client_request_id, e.client_request_id)

    async def test_a_bad_request_id_is_refused_before_anything_is_sent(self):
        for bad in ("short", "has spaces in it", "x" * 101, "umlaut-\u00e4\u00f6\u00fc", "line-break-1\n"):
            for name, request in (("order_send", pb.PlaceOrderRequest(symbol_id="7", type="market", quantity=dec(1))),
                                  ("order_cancel", pb.CancelOrderRequest(order_id="1")), ("order_modify", pb.ModifyOrderRequest(order_id="1")),
                                  ("position_close", pb.ClosePositionRequest(position_id="1", quantity=dec(1))),
                                  ("position_modify", pb.ModifyPositionRequest(position_id="1", stop_loss=pb.ProtectionChange(clear=True)))):
                request.client_request_id = bad
                await self.refused(getattr(self.account, name)(request), ValueError)
        self.assertEqual({}, self.state.calls)

    async def test_an_unknown_execution_is_not_reported_as_finished(self):
        self.state.trade_failure, self.state.command_state = grpc.StatusCode.UNAVAILABLE, pb.EXECUTION_UNKNOWN
        e = await self.refused(self.sugar.buy_market("EURUSD", 1), TradeOutcomeUnknown)
        command = await self.service.resolve_outcome(e, 2, poll_interval=0.05)
        self.assertEqual(pb.EXECUTION_UNKNOWN, command.state)
        self.assertGreater(self.state.count("GetCommand"), 2)

    async def test_resolve_outcome_waits_for_a_late_record_and_returns_none_without_one(self):
        lost = TradeOutcomeUnknown("OrderSend", "request-1", GUID, grpc.StatusCode.UNAVAILABLE)
        self.state.command_missing = 2
        self.assertEqual(pb.COMPLETED, (await self.service.resolve_outcome(lost, 5, poll_interval=0.01)).state)
        self.state.command_missing = 999
        self.assertIsNone(await self.service.resolve_outcome(lost, 5, poll_interval=0.01, no_record_after=0.1))
        self.assertIsNone(await self.service.resolve_outcome(lost, 0.2, poll_interval=0.01))
        self.assertEqual((GUID, 0), (self.state.metadata["GetCommand"]["id"], self.state.count("OrderSend")))
        self.assertIn("Check your open positions", str(lost))

    async def test_resolve_outcome_keeps_asking_through_an_outage(self):
        lost = TradeOutcomeUnknown("OrderSend", "request-1", GUID, grpc.StatusCode.UNAVAILABLE)
        self.state.command_failures = [(grpc.StatusCode.UNAVAILABLE, "")] * 4 + [(grpc.StatusCode.FAILED_PRECONDITION, "RATE_LIMITED"), (grpc.StatusCode.DEADLINE_EXCEEDED, "")]
        self.state.command_states = [pb.DISPATCHING, pb.SUBMITTED, pb.EXECUTION_UNKNOWN]
        self.assertEqual(pb.COMPLETED, (await self.service.resolve_outcome(lost, 10, poll_interval=0.01)).state)

    async def test_resolve_outcome_raises_the_original_when_it_cannot_know(self):
        lost = TradeOutcomeUnknown("OrderSend", "request-1", GUID, grpc.StatusCode.UNAVAILABLE)
        for failure in ((grpc.StatusCode.UNAVAILABLE, "SERVICE_STARTING: wait"), (grpc.StatusCode.NOT_FOUND, "TERMINAL_INSTANCE_NOT_FOUND: gone"),
                        (grpc.StatusCode.NOT_FOUND, "something else"), (grpc.StatusCode.UNAUTHENTICATED, "API_KEY_INVALID: no")):
            self.state.command_failures = [failure] * 99
            self.assertIs(lost, await self.refused(self.service.resolve_outcome(lost, 0.3, poll_interval=0.05), TradeOutcomeUnknown))

    async def test_a_question_the_network_failed_is_asked_again(self):
        made_up = [(grpc.StatusCode.RESOURCE_EXHAUSTED, "Received RST_STREAM with error code 11"), (grpc.StatusCode.PERMISSION_DENIED, "Received http2 header with status: 403"),
                   (grpc.StatusCode.UNIMPLEMENTED, "Received http2 header with status: 404"), (grpc.StatusCode.UNAUTHENTICATED, ""), (grpc.StatusCode.INTERNAL, "")]
        lost = TradeOutcomeUnknown("OrderSend", "request-1", GUID, grpc.StatusCode.UNAVAILABLE)
        first = pb.Command(client_request_id="request-1", operation="OrderSend", state=pb.SUBMITTED)
        for ask in (lambda: self.service.resolve_outcome(lost, 10, poll_interval=0.01), lambda: self.service.wait_for_result(first, 10, poll_interval=0.01),
                    lambda: self.service.wait_for("OrderSend", "request-1", 10, poll_interval=0.01)):
            self.state.command_failures = list(made_up)
            self.assertEqual(pb.COMPLETED, (await ask()).state)
        # an answer of the service to the question is final, but it is not a refusal of the order
        self.state.command_failures = [(grpc.StatusCode.PERMISSION_DENIED, "API_KEY_READ_ONLY: no")] * 9
        self.assertIs(lost, await self.refused(self.service.resolve_outcome(lost, 10, poll_interval=0.01), TradeOutcomeUnknown))

    async def test_resolve_outcome_takes_a_command_too(self):
        self.state.command_states = [pb.EXECUTION_UNKNOWN]
        command = pb.Command(client_request_id="request-1", operation="PositionClose", state=pb.EXECUTION_UNKNOWN)
        self.assertEqual(pb.COMPLETED, (await self.service.resolve_outcome(command, 5, poll_interval=0.01)).state)

    async def test_wait_for_result_polls_every_state_that_is_not_final(self):
        for state in (pb.ACCEPTED, pb.DISPATCHING, pb.SUBMITTED, pb.EXECUTION_UNKNOWN):
            for final in (pb.COMPLETED, pb.REJECTED, pb.EXPIRED_BEFORE_DISPATCH):
                self.state.command_states, self.state.command_state = [state, state], final
                first = pb.Command(client_request_id="request-1", operation="OrderSend", state=state)
                self.assertEqual(final, (await self.service.wait_for_result(first, 5, poll_interval=0.001)).state)
        self.state.calls = {}
        done = pb.Command(client_request_id="request-1", operation="OrderSend", state=pb.REJECTED)
        self.assertIs(done, (await self.service.wait_for_result(done)).message)
        self.assertEqual({}, self.state.calls)

    async def test_wait_for_result_never_claims_success(self):
        self.state.command_state = pb.SUBMITTED
        command = await self.sugar.buy_market("EURUSD", 1)
        self.assertEqual(pb.SUBMITTED, (await self.service.wait_for_result(command, 0.2, poll_interval=0.02)).state)
        self.state.command_failures = [(grpc.StatusCode.UNAVAILABLE, "")] * 99
        self.assertEqual(pb.SUBMITTED, (await self.service.wait_for_result(command, 0.2, poll_interval=0.02)).state)
        e = await self.refused(self.service.wait_for("OrderSend", "request-1", 0.2, poll_interval=0.02))
        self.assertEqual("request-1", e.client_request_id)
        self.assertEqual(1, self.state.count("OrderSend"))

    async def test_a_resting_order_is_not_waited_for(self):
        self.state.command_state = pb.SUBMITTED
        command = await self.sugar.buy_limit("EURUSD", 1, 1)
        self.assertEqual("o9", (await asyncio.wait_for(self.service.wait_for_result(command), 15)).order_id)
        self.assertEqual(0, self.state.count("GetCommand"))
        self.assertEqual("o9", (await asyncio.wait_for(self.service.wait_for("OrderSend", command.client_request_id), 15)).order_id)

    async def test_buy_market_and_wait_finds_the_position_of_a_submitted_order(self):
        self.state.command_states, self.state.command_position = [pb.DISPATCHING, pb.SUBMITTED], "p9"
        result = await self.sugar.buy_market_and_wait("EURUSD", 1000)
        self.assertEqual((pb.COMPLETED, "p9", Decimal(1000)), (result.command.state, result.position.id, result.filled))
        self.assertEqual(1, self.state.count("OrderSend"))

    async def test_buy_market_and_wait_never_takes_a_position_by_its_looks(self):
        part = pb.DecimalValue(value="400")
        self.state.opened = [pb.Position(id="n1", symbol_id="7", side="buy", quantity=part), pb.Position(id="n2", symbol_id="8", side="buy", quantity=part),
                             pb.Position(id="n3", symbol_id="7", side="sell", quantity=part)]
        result = await self.service.market_order_and_wait("EURUSD", "buy", 1000, poll_interval=0.01)
        self.assertEqual((None, None, None, ["n1", "n3"], False), (result.position, result.filled, result.is_new, [p.id for p in result.candidates], result.older_changed))
        # also one of exactly the same size and side: another program can have opened it
        self.state.opened, self.state.calls = [pb.Position(id="n4", symbol_id="7", side="buy", quantity=dec(1000))], {}
        result = await self.service.market_order_and_wait("EURUSD", "buy", 1000, poll_interval=0.01)
        self.assertEqual((None, None, ["n4"]), (result.position, result.filled, [p.id for p in result.candidates]))
        # with the id the broker gave, also when it is only in the confirmed position
        self.state.calls, self.state.command_position = {}, "n4"
        result = await self.service.market_order_and_wait("EURUSD", "buy", 1000, poll_interval=0.01)
        self.assertEqual(("n4", Decimal(1000), True, []), (result.position.id, result.filled, result.is_new, result.candidates))
        match = self.service._match(pb.Command(confirmed_position=pb.Position(id="n4")), "buy", Decimal(1000), {}, self.state.opened, "7")
        self.assertEqual("n4", match.position.id)
        # a rejected order never gets a position
        self.state.calls, self.state.command_state = {}, pb.REJECTED
        result = await self.service.market_order_and_wait("EURUSD", "buy", 1000, poll_interval=0.01)
        self.assertEqual((None, []), (result.position, result.candidates))

    async def test_buy_market_and_wait_sees_a_position_that_grew(self):
        self.state.opened, real = [], fake.Account.OpenedOrders

        async def grown(servicer, request, context):
            reply = await real(servicer, request, context)
            reply.positions[0].side = "buy"
            if self.state.count("OrderSend"):
                reply.positions[0].quantity.value = "1250.50"
            return reply
        with mock.patch.object(fake.Account, "OpenedOrders", grown):
            server, address = await fake.start(self.state)
            async with CTraderAccount("k", address) as account:
                result = await CTraderService(account).market_order_and_wait("EURUSD", "buy", 250, poll_interval=0.01)
            await server.stop(None)
        self.assertEqual((None, None, ["p1"], False), (result.position, result.filled, [p.id for p in result.candidates], result.older_changed))

    async def test_buy_market_and_wait_does_not_guess(self):
        one = pb.DecimalValue(value="1")
        for opened in ([], [pb.Position(id="n1", symbol_id="7", side="buy", quantity=one), pb.Position(id="n2", symbol_id="7", side="buy", quantity=one)]):
            self.state.opened, self.state.calls = opened, {}
            result = await self.service.market_order_and_wait("EURUSD", "buy", 1000, 1.0, poll_interval=0.02)
            self.assertEqual((pb.COMPLETED, None, None), (result.command.state, result.position, result.filled))
        self.state.command_state = pb.REJECTED
        result = await self.service.market_order_and_wait("EURUSD", "buy", 1)
        self.assertEqual((pb.REJECTED, None), (result.command.state, result.position))

    async def test_buy_market_and_wait_after_a_lost_answer(self):
        self.state.trade_failure, self.state.command_position = grpc.StatusCode.UNAVAILABLE, "p9"
        self.assertEqual("p9", (await self.sugar.buy_market_and_wait("EURUSD", 1000)).position.id)
        self.state.command_failures = [(grpc.StatusCode.UNAVAILABLE, "")] * 99
        e = await self.refused(self.sugar.buy_market_and_wait("EURUSD", 1000, 1.0), TradeOutcomeUnknown)
        self.assertEqual(self.state.requests["OrderSend"].client_request_id, e.client_request_id)
        self.assertEqual(2, self.state.count("OrderSend"))

    async def test_buy_market_and_wait_never_loses_the_request_id(self):
        self.state.command_state = pb.SUBMITTED
        task = asyncio.ensure_future(self.sugar.buy_market_and_wait("EURUSD", 1000))
        while not self.state.count("GetCommand") and not task.done():
            await asyncio.sleep(0.01)
        task.cancel()
        e = await self.refused(task, TradeOutcomeUnknown)
        self.assertEqual(self.state.requests["OrderSend"].client_request_id, e.client_request_id)
        self.state.trade_delay = 5  # cancelled while the order is being sent: no long wait
        with self.assertRaises(TradeOutcomeUnknown):
            await asyncio.wait_for(asyncio.wait_for(self.sugar.buy_market_and_wait("EURUSD", 1000), 2), 20)

    async def test_every_exception_of_a_trade_has_its_ids(self):
        await self.sign_in()
        for failure in (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.FAILED_PRECONDITION):
            self.state.trade_failure = failure
            for name, send in trades(self.account).items():
                e = await self.refused(send())
                self.assertEqual((self.state.requests[name].client_request_id, self.account.id), (e.client_request_id, e.connection_id))
        e = await self.refused(self.service.order("NOPE", "buy", "market", 1, client_request_id="request-1"))
        self.assertEqual(("SYMBOL_NOT_FOUND", "request-1"), (e.code, e.client_request_id))

    async def test_only_the_server_can_refuse_a_trade(self):
        made_up = {"reset 11": raw.reset(11), "reset 12": raw.reset(12), "reset 2": raw.reset(2), "reset 8": raw.reset(8), "goaway 11": raw.goaway(11),
                   "goaway 12": raw.goaway(12, last=1), "page 401": raw.page(401), "page 403": raw.page(403), "page 404": raw.page(404), "page 429": raw.page(429),
                   "page 502": raw.page(502), "redirect 307": raw.page(307), "redirect 301": raw.page(301), "no trailers": raw.no_trailers(),
                   "huge answer": raw.huge_answer(), "a bare status": raw.grpc_status(7, "")}
        for name, answer in made_up.items():
            with self.subTest(made_up=name):
                async with raw.Server(answer) as server, CTraderAccount("k", server.address, GUID, call_timeout=2.0) as account:
                    e = await self.refused(trades(account)["OrderSend"](), TradeOutcomeUnknown)
                    self.assertEqual((1, GUID), (server.requests, e.connection_id))
        for status, text, code in ((8, "RATE_LIMITED: slow down", "RATE_LIMITED"), (7, "API_KEY_READ_ONLY", "API_KEY_READ_ONLY"), (3, "bad side", "INVALID_ARGUMENT"),
                                   (9, "NOT_ENOUGH_MONEY", "NOT_ENOUGH_MONEY"), (7, "API key does not allow trading.", "PERMISSION_DENIED"), (6, "used", "ALREADY_EXISTS")):
            with self.subTest(sent=text):
                async with raw.Server(raw.grpc_status(status, text)) as server, CTraderAccount("k", server.address) as account:
                    e = await self.refused(trades(account)["OrderSend"]())
                    self.assertEqual((code, False, 32), (e.code, isinstance(e, TradeOutcomeUnknown), len(e.client_request_id)))

    async def test_a_refused_trade_is_an_ordinary_error(self):
        self.state.trade_failure, self.state.trade_detail = grpc.StatusCode.PERMISSION_DENIED, "API_KEY_READ_ONLY: no trading"
        e = await self.refused(self.sugar.sell_market("EURUSD", 1))
        self.assertNotIsInstance(e, TradeOutcomeUnknown)
        self.assertEqual(("API_KEY_READ_ONLY", 1), (e.code, self.state.count("OrderSend")))

    async def test_orders_carry_exact_decimals_and_the_callers_request_id(self):
        await self.service.order("eurusd", "buy", "limit", Decimal("1000.5"), Decimal("1.00001"), Decimal("0.00001"), None, "my-request-1")
        o = self.state.requests["OrderSend"]
        self.assertEqual(("7", "buy", "limit", "1000.5", "1.00001", "0.00001", "my-request-1"),
                         (o.symbol_id, o.side, o.type, o.quantity.value, o.price.value, o.stop_loss.value, o.client_request_id))
        self.assertFalse(o.HasField("take_profit"))

    async def test_bad_orders_are_refused_before_anything_is_sent(self):
        order = self.service.order
        for bad in (order("EURUSD", "long", "market", 1), order("EURUSD", "buy", "later", 1), order("EURUSD", "buy", "limit", 1),
                    order("EURUSD", "buy", "market", 0), order("EURUSD", "buy", "market", Decimal("NaN")),
                    order("EURUSD", "buy", "market", 1, client_request_id="short"), order("EURUSD", "buy", "market", 1, client_request_id="has spaces in it")):
            await self.refused(bad, ValueError)
        for bad in (order("EURUSD", "buy", "market", -1), order("EURUSD", "buy", "market", 1, 1), order("EURUSD", "buy", "limit", 1, -1),
                    order("EURUSD", "buy", "limit", 1, 0), order("EURUSD", "buy", "limit", 1, 1, 0), order("EURUSD", "buy", "limit", 1, 1, None, -1),
                    order("", "buy", "market", 1)):
            await self.refused(bad, ValueError)
        for bad in (order("EURUSD", "buy", "market", 0.1), order("EURUSD", "buy", "limit", 1, 1.1), self.sugar.close("p1", 1.5), self.sugar.protect("p1", 1.5),
                    self.sugar.buy_market("EURUSD", "1")):
            await self.refused(bad, TypeError)
        await self.refused(self.account.order_send(pb.CancelOrderRequest()), (TypeError, AttributeError))
        self.assertEqual("SYMBOL_NOT_FOUND", (await self.refused(order("NOPE", "buy", "market", 1))).code)
        self.assertEqual(0, self.state.count("OrderSend"))

    async def test_the_callers_request_is_not_changed(self):
        request = pb.CancelOrderRequest(order_id="o1")
        await self.account.order_cancel(request)
        await self.account.order_cancel(request)
        self.assertEqual("", request.client_request_id)
        self.assertEqual(2, self.state.count("OrderCancel"))

    async def test_sugar_sends_what_its_name_says(self):
        s, price = self.sugar, Decimal("1.1")
        for call, side, kind in ((s.buy_market("EURUSD", 1), "buy", "market"), (s.sell_market("EURUSD", 1), "sell", "market"),
                                 (s.buy_limit("EURUSD", 1, price), "buy", "limit"), (s.sell_limit("EURUSD", 1, price), "sell", "limit"),
                                 (s.buy_stop("EURUSD", 1, price), "buy", "stop"), (s.sell_stop("EURUSD", 1, price), "sell", "stop")):
            await call
            o = self.state.requests["OrderSend"]
            self.assertEqual((side, kind, kind != "market"), (o.side, o.type, o.HasField("price")))

    async def test_protect_changes_only_what_was_given(self):
        await self.sugar.protect("p1", take_profit=Decimal("1.2"))
        sent = self.state.requests["PositionModify"]
        self.assertEqual(("p1", "1.2", False), (sent.position_id, sent.take_profit.value.value, sent.HasField("stop_loss")))

    async def test_raw_requests_with_bad_values_are_refused_before_anything_is_sent(self):
        a, s, zero, one = self.account, self.sugar, dec(0), dec(1)
        market = {"symbol_id": "7", "side": "buy", "type": "market"}
        for bad in (a.order_send(pb.PlaceOrderRequest(type="market", quantity=one)), a.order_send(pb.PlaceOrderRequest(**market)),
                    a.order_send(pb.PlaceOrderRequest(**market, quantity=one, price=one)), a.order_send(pb.PlaceOrderRequest(**market, quantity=zero)),
                    a.order_send(pb.PlaceOrderRequest(**market, quantity=pb.DecimalValue(value="NaN"))),
                    a.order_send(pb.PlaceOrderRequest(**market, quantity=pb.DecimalValue())),
                    a.order_cancel(pb.CancelOrderRequest()), a.order_modify(pb.ModifyOrderRequest(price=one)),
                    a.order_modify(pb.ModifyOrderRequest(order_id="1", price=zero)),
                    a.position_close(pb.ClosePositionRequest(position_id="p1")), a.position_close(pb.ClosePositionRequest(quantity=one)),
                    a.position_close(pb.ClosePositionRequest(position_id="p1", quantity=zero)), a.position_modify(pb.ModifyPositionRequest(position_id="p1")),
                    a.position_modify(pb.ModifyPositionRequest(position_id="p1", stop_loss=pb.ProtectionChange(value=zero))),
                    a.connect(""), a.quote(" "), a.symbol_info(""), a.get_command("OrderSend", ""),
                    s.close(""), s.close("p1", 0), s.close("p1", -1), s.protect("p1"), s.protect("", 1), s.protect("p1", 0),
                    s.clear_protection("p1", False, False), s.clear_protection("")):
            await self.refused(bad, ValueError)
        self.assertEqual({}, self.state.calls)

    async def test_clear_protection_sends_clear(self):
        await self.sugar.clear_protection("p1", take_profit=False)
        sent = self.state.requests["PositionModify"]
        self.assertEqual(("p1", True, False), (sent.position_id, sent.stop_loss.clear, sent.HasField("take_profit")))
        await self.sugar.clear_protection("p1")
        self.assertTrue(self.state.requests["PositionModify"].take_profit.clear)

    async def test_close_sends_the_quantity_of_the_position_as_it_is(self):
        await self.sugar.close("p1")
        self.assertEqual("1000.50", self.state.requests["PositionClose"].quantity.value)
        self.assertEqual("POSITION_NOT_FOUND", (await self.refused(self.sugar.close("nope"))).code)
        self.assertEqual(1, self.state.count("PositionClose"))

    async def test_a_rejected_trade_is_a_command_and_not_an_exception(self):
        self.state.trade_state = pb.REJECTED
        self.assertEqual(pb.REJECTED, (await self.sugar.buy_market("EURUSD", 1)).state)

    async def test_close_all_stops_at_the_first_failure(self):
        self.assertEqual(2, len(await self.sugar.close_all()))
        self.assertEqual(("p2", "7"), (self.state.requests["PositionClose"].position_id, self.state.requests["PositionClose"].quantity.value))
        await self.sugar.close("p1", 500)
        self.assertEqual("500", self.state.requests["PositionClose"].quantity.value)
        refusal, lost = (grpc.StatusCode.FAILED_PRECONDITION, "NOT_ENOUGH_MONEY"), (grpc.StatusCode.UNAVAILABLE, "")
        self.state.opened, self.state.close_failures = [pb.Position(id="p3", symbol_id="7", quantity=dec(1))], [refusal, None, None]
        self.state.calls = {"OrderSend": 1}
        results = await self.sugar.close_all()
        self.assertEqual([("p1", True, "NOT_ENOUGH_MONEY"), ("p2", True, None), ("p3", True, None)], [(r.position_id, r.sent, r.error and r.error.code) for r in results])
        self.assertEqual(results[0].client_request_id, results[0].error.client_request_id)
        self.assertEqual(results[1].client_request_id, results[1].command.client_request_id)
        self.state.close_failures, self.state.calls = [None, lost], {"OrderSend": 1}
        results = await self.sugar.close_all()
        self.assertEqual([("p1", True, None), ("p2", True, "TRADE_OUTCOME_UNKNOWN"), ("p3", False, None)], [(r.position_id, r.sent, r.error and r.error.code) for r in results])
        self.assertEqual((2, results[0].client_request_id), (self.state.count("PositionClose"), results[0].command.client_request_id))
        self.assertEqual(self.state.requests["PositionClose"].client_request_id, results[1].client_request_id)
        self.state.trade_state, self.state.calls = pb.EXECUTION_UNKNOWN, {}
        self.assertEqual([True, False], [r.sent for r in await self.sugar.close_all()])

    async def test_close_all_reports_a_position_without_a_size(self):
        self.state.opened, self.state.calls = [pb.Position(id="p3", symbol_id="7")], {"OrderSend": 1}
        results = await self.sugar.close_all()
        self.assertEqual([(True, None), (True, None), (False, "POSITION_QUANTITY_UNAVAILABLE")], [(r.sent, r.error and r.error.code) for r in results])


class Proxy:
    """Passes bytes to the fake service and counts the open client sockets."""

    def __init__(self, target):
        self.port = int(target.split(":")[-1])
        self.open = 0
        self.frozen = False  # the link stays open, but no byte moves
        self.tasks = []
        self.writers = []

    async def __aenter__(self):
        self.server = await asyncio.start_server(self.serve, "127.0.0.1", 0)
        self.address = "http://127.0.0.1:%d" % self.server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, *_):
        self.server.close()
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        for writer in self.writers:
            writer.close()
        await asyncio.sleep(0.05)

    async def serve(self, reader, writer):
        self.open += 1
        self.tasks.append(asyncio.current_task())
        out_reader, out_writer = await asyncio.open_connection("127.0.0.1", self.port)
        self.writers += [writer, out_writer]
        back = asyncio.ensure_future(self.pump(out_reader, writer))
        self.tasks.append(back)
        await self.pump(reader, out_writer)
        self.open -= 1
        out_writer.close()
        writer.close()

    async def pump(self, reader, writer):
        with contextlib.suppress(OSError):
            while data := await reader.read(65536):
                while self.frozen:
                    await asyncio.sleep(0.05)
                writer.write(data)
                await writer.drain()


class StreamTests(FakeServiceTest):
    async def test_a_stream_reconnects_when_the_service_is_briefly_away(self):
        self.state.fail_streams = 1
        lost, seen = [], []
        async with contextlib.aclosing(self.account.on_quotes(["7"], on_reconnect=lambda name, reason: lost.append(reason))) as events:
            async for e in events:
                seen.append((e.sequence, e.quote.symbol_id))
                if len(seen) == 2:
                    break
        self.assertEqual([(1, "7"), (1, "7")], seen)
        self.assertEqual((2, ["SERVICE_STARTING"]), (self.state.count("OnQuotes"), [x.code for x in lost]))

    async def test_a_stream_that_ends_normally_subscribes_again(self):
        lost, seen = [], 0
        async with contextlib.aclosing(self.account.on_quotes(["7"], on_reconnect=lambda name, reason: lost.append(reason))) as events:
            async for _ in events:
                seen += 1
                if seen == 3:
                    break
        self.assertEqual((3, ["STREAM_ENDED", "STREAM_ENDED"]), (self.state.count("OnQuotes"), [x.code for x in lost]))
        self.assertEqual(grpc.StatusCode.OK, lost[0].status_code)

    async def first(self, stream, n=1):
        got = []
        async with contextlib.aclosing(stream) as events:
            async for e in events:
                got.append(e)
                if len(got) == n:
                    return got

    async def test_a_stream_subscribes_again_after_every_short_failure(self):
        code = grpc.StatusCode
        told = []
        for failure in ((code.UNAVAILABLE, "SERVICE_STARTING: wait"), (code.INTERNAL, "stream reset"), (code.UNKNOWN, ""), (code.CANCELLED, ""),
                        (code.RESOURCE_EXHAUSTED, "Trade consumer is too slow; reconnect."), (code.RESOURCE_EXHAUSTED, "AUTHORITY_BUSY: wait"),
                        (code.FAILED_PRECONDITION, "RATE_LIMITED"), (code.FAILED_PRECONDITION, "ACCOUNT_RESYNCHRONIZATION_REQUIRED"),
                        (code.FAILED_PRECONDITION, "TRADE_HISTORY_OVERFLOW_RESYNCHRONIZE")):
            with self.subTest(failure=failure):
                self.state.stream_failures, told[:] = [failure], []
                await asyncio.wait_for(self.first(self.account.on_quotes(["7"], on_reconnect=lambda name, reason: told.append((name, reason.status_code)))), 30)
                self.assertEqual([("OnQuotes", failure[0])], told)

    async def test_a_stream_ends_on_every_other_reason(self):
        code = grpc.StatusCode
        for failure in ((code.NOT_FOUND, "TERMINAL_INSTANCE_NOT_FOUND: gone"), (code.FAILED_PRECONDITION, "REAUTHENTICATION_REQUIRED"), (code.PERMISSION_DENIED, ""),
                        (code.INTERNAL, "SOME_REASON: text"), (code.UNKNOWN, "SOME_REASON"), (code.INVALID_ARGUMENT, "bad"), (code.UNAUTHENTICATED, "API_KEY_INVALID: no")):
            with self.subTest(failure=failure):
                self.state.stream_failures = [failure] * 2
                self.assertEqual(failure[0], (await self.refused(asyncio.wait_for(self.first(self.account.on_quotes(["7"])), 30))).status_code)
                self.assertEqual(1, len(self.state.stream_failures))

    async def test_a_slow_loop_gets_the_newest_prices(self):
        self.state.burst, got = 200, []
        async with self.account.on_quotes(["7", "8"]) as stream:
            got.append(await stream.__anext__())
            for _ in range(400):  # the loop of the caller is busy until all 400 events have arrived
                await asyncio.sleep(0.2)
                if [e.quote.timestamp_ms for e in list(stream._feed.waiting.values())[-2:]] == [199, 199]:
                    break
            got += [await stream.__anext__(), await stream.__anext__()]
        self.assertEqual([("7", 0), ("7", 199), ("8", 199)], [(e.quote.symbol_id, e.quote.timestamp_ms) for e in got])
        async with self.account.on_account() as stream:
            await stream.__anext__()
            for _ in range(400):
                await asyncio.sleep(0.2)
                if max([e.sequence for e in stream._feed.waiting.values()], default=0) > 10:
                    break
            self.assertEqual(1, len(stream._feed.waiting))
            self.assertGreater((await stream.__anext__()).sequence, 10)

    async def test_a_loop_that_blocks_gets_the_newest_price_of_every_symbol(self):
        """No network and no clock: the events are there as soon as the event loop may read them, one at a time, as gRPC does it."""
        arrived = asyncio.Queue()

        class Call:
            async def read(self):
                event = await arrived.get()
                await asyncio.sleep(0)
                return event

        async def subscribe():
            return Call()
        patch = mock.patch.object(stream_module, "_CATCH_UP", 20.0)  # a busy computer must not decide the test
        patch.start()
        self.addCleanup(patch.stop)
        stream = EventStream(_Feed("OnQuotes", subscribe, lambda call: arrived.put_nowait(grpc.aio.EOF), lambda: False, None, lambda: 60.0))
        number, names = 0, [str(n) for n in range(6)]
        arrived.put_nowait(pb.StreamEvent(quote=pb.Quote(symbol_id="0")))
        await stream.__anext__()
        time.sleep(0.2)
        for _ in range(10):
            for _ in range(4):  # what arrives while the loop stands still
                number += 1
                for name in names:
                    arrived.put_nowait(pb.StreamEvent(quote=pb.Quote(symbol_id=name, timestamp_ms=number)))
            got = await asyncio.wait_for(stream.__anext__(), 30)
            self.assertEqual(number, got.quote.timestamp_ms)  # not one of the older ones
            time.sleep(0.2)  # the whole event loop stands still
        await stream.aclose()

    async def test_stop_ends_the_loop_quietly_from_anywhere(self):
        loop = asyncio.get_running_loop()
        for name, stopper in (("a task", lambda s: loop.call_later(0.2, s.stop)), ("a thread", lambda s: threading.Timer(0.2, s.stop).start()),
                              ("a close in another task", lambda s: loop.call_later(0.2, lambda: asyncio.ensure_future(s.aclose()))), ("before", lambda s: s.stop())):
            for endless in (True, False):
                with self.subTest(by=name, endless=endless):
                    stream = self.account.on_account() if endless else self.account.on_quotes(["quiet"])
                    stopper(stream)

                    async def read():
                        async for _ in stream:
                            pass
                    await asyncio.wait_for(read(), 30)
                    with self.assertRaises(StopAsyncIteration):
                        await stream.__anext__()
                    await stream.aclose()
        self.assertEqual(set(), self.account._open_streams)

    async def test_stop_works_in_a_signal_handler(self):
        stream = self.account.on_account()
        before = signal.signal(signal.SIGINT, lambda *_: stream.stop())
        try:
            asyncio.get_running_loop().call_later(0.2, signal.raise_signal, signal.SIGINT)
            async for _ in stream:
                pass
        finally:
            signal.signal(signal.SIGINT, before)

    async def test_a_forgotten_stream_ends_by_itself(self):
        async for _ in self.account.on_account():
            break
        for _ in range(100):
            if not self.account._open_streams:
                break
            await asyncio.sleep(0.01)
        self.assertEqual(set(), self.account._open_streams)

    async def test_a_failing_callback_does_not_stop_the_stream(self):
        def broken(name, reason):
            raise RuntimeError("a mistake of the caller")
        with self.assertLogs("MetaRpcCTrader", "ERROR"):
            self.assertEqual(2, len(await asyncio.wait_for(self.first(self.account.on_quotes(["7"], on_reconnect=broken), 2), 30)))

    async def test_a_silent_stream_is_dropped_and_opened_again(self):
        self.account.stream_silence_timeout, self.state.silent_streams = 1.5, 1
        told = []
        # the first subscription sends one event and is then silent, so is the second ("quiet")
        await asyncio.wait_for(self.first(self.account.on_quotes(["quiet"], on_reconnect=lambda name, reason: told.append(reason.code)), 2), 60)
        self.assertEqual({"STREAM_SILENT"}, set(told))
        self.assertEqual(len(told) + 1, self.state.count("OnQuotes"))
        self.assertEqual(45.0, CTraderAccount("k").stream_silence_timeout)

    async def test_cancelling_a_stream_that_waits_is_quiet(self):
        for wait in (0.3, 1.0):
            self.state.stream_failures = [(grpc.StatusCode.UNAVAILABLE, "")] * 99
            task = asyncio.ensure_future(self.first(self.account.on_quotes(["7"])))
            await asyncio.sleep(wait)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

    async def test_a_dead_link_is_noticed_by_pings(self):
        options = dict(account_module._CHANNEL_OPTIONS)
        self.assertEqual((20_000, 10_000, 10_000, 0, 0), tuple(options["grpc." + n] for n in ("keepalive_time_ms", "keepalive_timeout_ms", "http2.ping_timeout_ms", "http2.max_pings_without_data", "enable_retries")))
        with mock.patch.object(account_module, "_CHANNEL_OPTIONS", tuple({**options, "grpc.keepalive_time_ms": 1000, "grpc.keepalive_timeout_ms": 500, "grpc.http2.ping_timeout_ms": 500}.items())):
            async with Proxy(self.address) as proxy:
                account = CTraderAccount("key-1", proxy.address)
                told = []
                stream = account.on_account(on_reconnect=lambda name, reason: told.append(reason.status_code))
                async with contextlib.aclosing(stream) as events:
                    await events.__anext__()
                    proxy.frozen = True
                    for _ in range(150):  # about 1.5 s; never without the pings
                        await asyncio.sleep(0.2)
                        if told:
                            break
                self.assertIn(grpc.StatusCode.UNAVAILABLE, told)
                await account.close()

    async def test_a_quote_stream_needs_one_to_twenty_symbols(self):
        for bad in ([], [str(i) for i in range(21)], ["7", ""]):
            with self.assertRaises(ValueError):
                self.account.on_quotes(bad)
        self.assertEqual({}, self.state.calls)

    async def test_close_ends_a_waiting_stream_with_an_error_and_not_a_cancelled_task(self):
        async def read():
            async for _ in self.account.on_quotes(["quiet"]):
                pass
        task = asyncio.ensure_future(read())
        while not self.state.count("OnQuotes"):
            await asyncio.sleep(0.01)
        await asyncio.sleep(0.2)
        await self.account.close()
        self.assertEqual("ACCOUNT_CLOSED", (await self.refused(asyncio.wait_for(task, 30))).code)

    async def test_close_after_a_stream_closes_the_socket(self):
        for how in ("left", "cancelled", "reconnected"):
            with self.subTest(how=how):
                async with Proxy(self.address) as proxy:
                    account = CTraderAccount("key-1", proxy.address)
                    gc.disable()
                    try:
                        if how == "cancelled":
                            with self.assertRaises(asyncio.TimeoutError):
                                await asyncio.wait_for(self.endless(account), 0.5)
                        else:
                            self.state.fail_streams = 1 if how == "reconnected" else 0
                            seen = 0
                            async with contextlib.aclosing(account.on_quotes(["7"])) as events:
                                async for _ in events:
                                    seen += 1
                                    if seen == (2 if how == "reconnected" else 1):
                                        break
                        self.assertEqual(1, proxy.open)
                        await account.close()
                        for _ in range(100):
                            if not proxy.open:
                                break
                            await asyncio.sleep(0.02)
                        self.assertEqual(0, proxy.open)
                    finally:
                        gc.enable()

    @staticmethod
    async def endless(account):
        async for _ in account.on_account():
            pass

    async def test_a_stream_stops_on_a_real_error(self):
        async def read():
            async for _ in self.account.on_trade():
                pass
        self.assertEqual("INSUFFICIENT_FUNDS", (await self.refused(asyncio.wait_for(read(), 30))).code)
        self.assertEqual(1, self.state.count("OnTrade"))

    async def test_a_stream_can_be_stopped_by_the_caller(self):
        seen = 0
        async with contextlib.aclosing(self.account.on_account()) as events:
            async for _ in events:
                seen += 1
                if seen == 3:
                    break
        self.assertEqual((3, 1), (seen, self.state.count("OnAccount")))

        async def endless():
            async for _ in self.account.on_account():
                pass
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(endless(), 0.3)


class ConnectionTests(FakeServiceTest):
    """One operation, one connection: a later connect never moves it."""

    async def two(self):
        await self.sign_in()
        return self.account.id

    async def test_a_running_order_stays_on_its_connection(self):
        first = await self.two()
        self.state.symbols_delay = 0.3
        for call, operation in ((lambda: self.sugar.buy_market("EURUSD", 1), "OrderSend"), (lambda: self.sugar.buy_market_and_wait("EURUSD", 1), "OrderSend")):
            self.service._symbols.clear()
            await self.account.connect("42")
            first = self.account.id
            task = asyncio.ensure_future(call())
            await asyncio.sleep(0.1)
            await self.account.connect("43")
            await task
            self.assertEqual((first, "7"), (self.state.metadata[operation]["id"], self.state.requests[operation].symbol_id))

    async def test_a_prepared_call_stays_on_its_connection(self):
        first = await self.two()
        self.state.trade_state = pb.COMPLETED
        prepared = {
            "OrderSend": self.sugar.buy_market("EURUSD", 1), "PositionClose": self.sugar.close("p1"), "PositionModify": self.sugar.protect("p1", 1),
            "OrderCancel": self.account.order_cancel(pb.CancelOrderRequest(order_id="1")), "OrderModify": self.account.order_modify(pb.ModifyOrderRequest(order_id="1")),
            "AccountSummary": self.service.balance(), "Quote": self.service.quote("EURUSD"), "OpenedOrders": self.service.positions("EURUSD"),
            "GetCommand": self.account.get_command("OrderSend", "request-1")}
        stream, disconnect = self.account.on_quotes(["7"]), self.account.disconnect()
        await self.account.connect("43")
        for name, call in prepared.items():
            await call
            self.assertEqual(first, self.state.metadata[name]["id"], name)
        await StreamTests.first(self, stream)
        self.assertEqual(first, self.state.metadata["OnQuotes"]["id"])
        await disconnect
        self.assertEqual(first, self.state.metadata["Disconnect"]["id"])

    async def test_close_all_stays_on_its_connection(self):
        first = await self.two()
        call = self.sugar.close_all("EURUSD")
        await self.account.connect("43")
        self.assertEqual(["p1"], [r.position_id for r in await call])
        self.assertEqual(first, self.state.metadata["PositionClose"]["id"])

    async def test_a_read_that_is_retried_stays_on_its_connection(self):
        first = await self.two()
        self.state.fail_reads = 2
        task = asyncio.ensure_future(self.account.symbols())
        await asyncio.sleep(0.1)
        await self.account.connect("43")
        self.assertEqual("7", (await task).instruments[0].id)
        self.assertEqual(first, self.state.metadata["Symbols"]["id"])

    async def test_a_stream_that_subscribes_again_stays_on_its_connection(self):
        first, seen = await self.two(), []
        async with contextlib.aclosing(self.account.on_quotes(["7"])) as events:
            async for _ in events:
                seen.append(self.state.metadata["OnQuotes"]["id"])
                if len(seen) == 1:
                    await self.account.connect("43")
                if len(seen) == 3:
                    break
        self.assertEqual([first] * 3, seen)

    async def test_results_are_asked_on_the_connection_of_the_trade(self):
        first = await self.two()
        command = await self.sugar.buy_market("EURUSD", 1)
        self.state.trade_failure = grpc.StatusCode.UNAVAILABLE
        lost = await self.refused(self.sugar.buy_market("EURUSD", 1), TradeOutcomeUnknown)
        await self.account.connect("43")
        for call in (lambda: self.service.resolve_outcome(lost), lambda: self.service.wait_for_result(command), lambda: self.service.resolve_outcome(command),
                     lambda: self.service.wait_for("OrderSend", command.client_request_id), lambda: self.account.get_command("OrderSend", "request-1", connection_id=first)):
            self.state.metadata.pop("GetCommand", None)
            await call()
            self.assertEqual(first, self.state.metadata["GetCommand"]["id"])
        self.assertEqual(first, lost.connection_id)

    async def test_symbols_belong_to_a_connection(self):
        first = await self.two()
        await self.sugar.buy_market("EURUSD", 1)
        self.assertEqual("7", self.state.requests["OrderSend"].symbol_id)
        await self.account.connect("43")
        await self.sugar.buy_market("EURUSD", 1)
        self.assertEqual("41", self.state.requests["OrderSend"].symbol_id)
        self.assertEqual("7", (await self.service.symbol("EURUSD", connection_id=first)).id)
        self.assertEqual(2, self.state.count("Symbols"))
        for _ in range(20):
            await self.account.connect("42")
            await self.service.symbol("EURUSD")
        self.assertLess(len(self.service._symbols), 10)

    async def test_an_empty_list_is_not_kept_and_a_miss_is_read_once_more(self):
        self.state.no_symbols = True
        self.assertEqual("SYMBOL_NOT_FOUND", (await self.refused(self.service.symbol("EURUSD"))).code)
        self.state.no_symbols, self.state.instruments = False, [("7", "EURUSD")]
        self.assertEqual("7", (await self.service.symbol("EURUSD")).id)
        self.state.instruments, self.state.calls = [("7", "EURUSD"), ("9", "NEW")], {}
        self.assertEqual("9", (await self.service.symbol("NEW")).id)
        self.assertEqual(1, self.state.count("Symbols"))
        await self.refused(self.service.symbol("NOPE"))
        self.assertEqual(2, self.state.count("Symbols"))

    async def test_names_that_fit_twice_are_refused(self):
        self.state.instruments = [("1", "US30"), ("2", "us30"), ("3", "Twice"), ("4", "Twice"), ("5", "Gold"), ("6", "5"), ("7", "x")]
        find = self.service.symbol
        self.assertEqual(["1", "2", "5", "6", "7", "7"], [(await find(n)).id for n in ("US30", "us30", "gold", "5", "7", "X")])  # a name wins over an id
        for name in ("Us30", "Twice", "twice"):
            e = await self.refused(self.sugar.buy_market(name, 1))
            self.assertEqual("SYMBOL_AMBIGUOUS", e.code)
        self.assertEqual(0, self.state.count("OrderSend"))

    async def test_the_list_helpers_ask_for_1000(self):
        await self.service.history(1, 2)
        await self.service.bars("EURUSD", "M1", 1, 2)
        self.assertEqual((1000, 1000, "7"), (self.state.requests["History"].limit, self.state.requests["Bars"].limit, self.state.requests["Bars"].symbol_id))


class ReusedIdTests(FakeServiceTest):
    """One id, disconnected and opened again for another account."""

    async def asyncSetUp(self):
        await super().asyncSetUp()
        await self.account.close()
        self.account = CTraderAccount("key-1", self.address, GUID)
        self.service = CTraderService(self.account)
        self.sugar = CTraderSugar(self.service)
        await self.account.connect("42", "grant-1")

    async def test_the_symbol_list_is_read_again(self):
        await self.sugar.buy_market("EURUSD", 1)
        await self.account.disconnect()
        await self.account.connect("43")
        await self.sugar.buy_market("EURUSD", 1)
        self.assertEqual((GUID, "41", 2), (self.account.id, self.state.requests["OrderSend"].symbol_id, self.state.count("Symbols")))
        await self.account.connect("43")  # also after a connect alone
        await self.service.symbol("EURUSD")
        self.assertEqual(3, self.state.count("Symbols"))

    async def test_nothing_started_before_goes_to_the_new_account(self):
        prepared = [self.sugar.buy_market("EURUSD", 1), self.sugar.close("p1"), self.sugar.close_all(), self.account.symbols(), self.service.balance(),
                    self.sugar.buy_market_and_wait("EURUSD", 1), self.account.get_command("OrderSend", "request-1"), self.account.disconnect()]
        stream = self.account.on_quotes(["7"])
        await self.account.disconnect()
        await self.account.connect("43")
        self.state.calls = {}
        for call in prepared:
            e = await self.refused(call)
            self.assertEqual(("CONNECTION_REPLACED", GUID), (e.code, e.connection_id))
        self.assertEqual("CONNECTION_REPLACED", (await self.refused(StreamTests.first(self, stream))).code)
        self.assertEqual({}, self.state.calls)

    async def test_a_running_stream_does_not_move_to_the_new_account(self):
        seen = 0

        async def read():
            nonlocal seen
            async for _ in self.account.on_quotes(["7"]):
                seen += 1
                if seen == 1:
                    await self.account.disconnect()
                    await self.account.connect("43")
        self.assertEqual("CONNECTION_REPLACED", (await self.refused(asyncio.wait_for(read(), 30))).code)
        self.assertEqual(1, self.state.count("OnQuotes"))

    async def test_calls_wait_while_the_id_is_being_opened_for_another_account(self):
        gate, real = asyncio.Event(), fake.Connection.Connect

        async def slow(servicer, request, context):
            await gate.wait()
            return await real(servicer, request, context)
        with mock.patch.object(fake.Connection, "Connect", slow):
            server, address = await fake.start(self.state)
            async with CTraderAccount("k", address, GUID) as account:
                for fails in (True, False):
                    gate.set()
                    await account.connect("42", "grant-1")
                    gate.clear()
                    order = asyncio.ensure_future(trades(account)["OrderSend"]())
                    await asyncio.wait((order,), timeout=0)
                    self.state.connect_failure = (grpc.StatusCode.ALREADY_EXISTS, "CONNECTION_ID_IN_USE: no") if fails else None
                    before, connect = self.state.count("OrderSend"), asyncio.ensure_future(account.connect("43"))
                    await asyncio.sleep(0.1)
                    late = asyncio.ensure_future(account.order_send(pb.PlaceOrderRequest(symbol_id="7", side="buy", type="market", quantity=dec(1)),
                                                                    connection_id=account._pin(GUID)))
                    await asyncio.sleep(0.1)
                    self.assertFalse(late.done())
                    gate.set()
                    await asyncio.wait((connect, late, order))
                    if fails:
                        self.assertIsNone(late.exception())
                        self.assertEqual("CONNECTION_ID_IN_USE", connect.exception().code)
                    else:
                        self.assertEqual("CONNECTION_REPLACED", late.exception().code)
                    self.assertLessEqual(self.state.count("OrderSend") - before, 2)
            await server.stop(None)

    async def test_a_refused_connect_keeps_the_ids_that_were_there(self):
        self.state.connect_failure = grpc.StatusCode.ALREADY_EXISTS, "CONNECTION_ID_IN_USE: no"
        e = await self.refused(self.account.connect("43"))
        self.assertEqual((GUID, (GUID,)), (e.connection_id, self.account.connection_ids))
        self.assertEqual([], await self.account.disconnect_all())
        self.assertEqual([GUID], self.state.disconnected)


    async def test_calls_made_while_an_id_is_closed_do_not_go_to_the_next_account(self):
        await self.account.disconnect()
        late = [self.account.order_send(pb.PlaceOrderRequest(symbol_id="7", side="buy", type="market", quantity=dec(1))), self.account.symbols()]
        self.state.calls, self.state.connect_failure = {}, (grpc.StatusCode.UNAVAILABLE, "")  # the answer is lost: the id may belong to account 43 now
        await self.refused(self.account.connect("43"))
        for call in late:
            self.assertEqual("CONNECTION_REPLACED", (await self.refused(call)).code)
        self.assertEqual({"Connect": 1}, self.state.calls)

    async def test_a_lost_connect_to_another_account_ends_what_was_started(self):
        order, stream = trades(self.account)["OrderSend"], self.account.on_quotes(["7"])
        prepared = self.account.position_close(pb.ClosePositionRequest(position_id="p1", quantity=dec(1)))
        self.state.connect_failure = grpc.StatusCode.UNAVAILABLE, ""
        await self.refused(self.account.connect("43"))
        self.state.calls = {}
        for call in (prepared, StreamTests.first(self, stream)):
            self.assertEqual("CONNECTION_REPLACED", (await self.refused(call)).code)
        self.assertEqual({}, self.state.calls)
        self.assertIsNotNone(order)

    async def test_two_connects_at_the_same_time_with_one_id(self):
        done = await asyncio.gather(self.account.connect("43"), self.account.connect("44"), self.account.connect("42"), return_exceptions=True)
        self.assertEqual(["43", "44", "42"], [d.account_id for d in done])
        self.assertEqual({}, self.account._switching)


    async def test_every_spelling_of_an_id_is_the_same_connection(self):
        for spelling in (GUID.upper(), GUID.replace("-", ""), GUID.replace("-", "").upper()):
            with self.subTest(spelling=spelling):
                async with CTraderAccount("key-1", self.address, spelling) as account:
                    service, sugar = CTraderService(account), CTraderSugar(account)
                    self.assertEqual(GUID, account.id)
                    await account.connect("42", "grant-1")
                    await sugar.buy_market("EURUSD", 1)
                    prepared, stream = sugar.buy_market("EURUSD", 1), account.on_quotes(["7"], connection_id=spelling)
                    await account.disconnect(connection_id=spelling)
                    self.assertEqual((GUID, ()), (self.state.metadata["Disconnect"]["id"], account.connection_ids))
                    late = trades(account)["OrderSend"]()
                    self.state.connect_failure, self.state.calls = (grpc.StatusCode.UNAVAILABLE, ""), {}
                    await self.refused(account.connect("43"))  # the answer is lost: the id may be account 43 now
                    for call in (prepared, late, StreamTests.first(self, stream)):
                        self.assertEqual("CONNECTION_REPLACED", (await self.refused(call)).code)
                    self.assertEqual({"Connect": 1}, self.state.calls)
                    await account.connect("43")
                    command = await sugar.buy_market("EURUSD", 1)
                    self.assertEqual(("41", GUID, GUID), (self.state.requests["OrderSend"].symbol_id, command.connection_id, self.state.metadata["OrderSend"]["id"]))
                    for ask in (lambda: service.wait_for("OrderSend", command.client_request_id, connection_id=spelling), lambda: service.wait_for_result(command, connection_id=spelling),
                                lambda: service.resolve_outcome(TradeOutcomeUnknown("OrderSend", command.client_request_id, spelling, grpc.StatusCode.UNAVAILABLE))):
                        self.state.metadata.pop("GetCommand", None)
                        await ask()
                        self.assertEqual(GUID, self.state.metadata["GetCommand"]["id"])
                    self.assertEqual([], await account.disconnect_all())
        # request ids are used as they are: the service does not change them
        await self.account.order_cancel(pb.CancelOrderRequest(order_id="1", client_request_id="SIGNAL-Ab"))
        self.assertEqual("SIGNAL-Ab", self.state.requests["OrderCancel"].client_request_id)


class BillingTests(FakeServiceTest):
    async def test_an_id_that_was_resumed_is_closed_too(self):
        for how in ("connect_by_token", "reconnect", "account_summary"):
            self.state.disconnected = []
            async with CTraderAccount("key-1", self.address, GUID) as account:
                await getattr(account, how)()
                self.assertEqual((GUID,), account.connection_ids)
                self.assertEqual([], await account.disconnect_all())
                self.assertEqual([GUID], self.state.disconnected)
                await account.disconnect_all()
                self.assertEqual([GUID], self.state.disconnected)

    async def test_an_id_of_your_own_counts_from_the_first_thing_that_is_sent(self):
        code = grpc.StatusCode

        async def stream(account):
            await StreamTests.first(self, account.on_quotes(["7"]))

        async def lost_read(account):
            self.state.fail_all = code.UNAVAILABLE
            await self.refused(account.account_summary())
            self.state.fail_all = None

        async def refused_read(account):
            self.state.read_failures = [(code.FAILED_PRECONDITION, "REAUTHENTICATION_REQUIRED")]
            await self.refused(account.opened_orders())

        async def lost_trade(account):
            self.state.trade_failure = code.UNAVAILABLE
            await self.refused(trades(account)["PositionClose"](), TradeOutcomeUnknown)
            self.state.trade_failure = None
        for what in (stream, lost_read, refused_read, lost_trade, lambda a: trades(a)["PositionClose"](), lambda a: a.get_command("OrderSend", "request-1")):
            for spelling in (GUID, GUID.upper(), GUID.replace("-", "")):
                self.state.disconnected = []
                async with CTraderAccount("key-1", self.address, spelling) as account:
                    self.assertEqual((), account.connection_ids)
                    self.assertEqual([], await account.disconnect_all())
                    self.assertEqual([], self.state.disconnected)  # nothing was sent yet
                    await what(account)
                    self.assertEqual((GUID,), account.connection_ids)
                    self.assertEqual([], await account.disconnect_all())
                    self.assertEqual(([GUID], ()), (self.state.disconnected, account.connection_ids))
        async with CTraderAccount("key-1", self.address, GUID) as account:  # the service says that it is not open
            await account.account_summary()
            self.state.read_failures = [(code.NOT_FOUND, "TERMINAL_INSTANCE_NOT_FOUND: gone")]
            await self.refused(account.opened_orders())
            self.assertEqual((), account.connection_ids)
            await account.account_summary()
            self.state.trade_failure, self.state.trade_detail = code.NOT_FOUND, "TERMINAL_INSTANCE_NOT_FOUND: gone"
            await self.refused(trades(account)["PositionClose"]())
            self.assertEqual((), account.connection_ids)

    async def test_connect_after_connect_by_token_does_not_end_streams_of_the_same_account(self):
        self.state.accounts[GUID] = "42"
        real = fake.Connection.ConnectByToken

        async def by_token(servicer, request, context):
            reply = await real(servicer, request, context)
            reply.data.account_id = "42"
            return reply
        with mock.patch.object(fake.Connection, "ConnectByToken", by_token):
            server, address = await fake.start(self.state)
        async with CTraderAccount("key-1", address, GUID) as account:
            await account.connect_by_token()
            stream = account.on_quotes(["7"])
            await account.connect("42", "grant-1")
            self.assertEqual(1, len(await StreamTests.first(self, stream)))
            stream = account.on_quotes(["7"])
            await account.connect("43", "grant-1")
            self.assertEqual("CONNECTION_REPLACED", (await self.refused(StreamTests.first(self, stream))).code)
        async with CTraderAccount("key-1", address, GUID) as account:
            await account.connect_by_token()  # account 42
            stream = account.on_quotes(["7"])
            await account.connect("43", "grant-1")
            self.assertEqual("CONNECTION_REPLACED", (await self.refused(StreamTests.first(self, stream))).code)
        await server.stop(None)

    async def test_a_second_ctrl_c_does_not_stop_the_disconnect(self):
        await self.account.connect("42", "grant-1")
        self.state.disconnect_delay, self.state.disconnected = 0.3, []
        before = asyncio.all_tasks()
        task = asyncio.ensure_future(self.account.disconnect_all())
        await asyncio.sleep(0.1)
        for other in asyncio.all_tasks() - before:  # what asyncio.run does after the second Ctrl+C
            if "Server" not in repr(other) and "fake.py" not in repr(other):
                other.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(((), {self.account.id}), (self.account.connection_ids, set(self.state.disconnected)))

    async def test_a_lost_connect_survives_a_refused_repeat(self):
        await self.account.authenticate(pb.AuthenticationRequest())
        self.state.connect_failure = grpc.StatusCode.UNAVAILABLE, ""
        lost = (await self.refused(self.account.connect("42"))).connection_id
        self.state.connect_failure = grpc.StatusCode.RESOURCE_EXHAUSTED, "AUTHORITY_BUSY: wait"
        e = await self.refused(self.account.connect("42"))
        self.assertEqual((lost, (lost,)), (e.connection_id, self.account.connection_ids))
        await self.account.connect("42")
        self.assertEqual((lost, (lost,)), (self.account.id, self.account.connection_ids))

    async def test_disconnect_all_goes_on_after_errors(self):
        ids = []
        for n in range(4):
            await self.account.connect("42", "grant-1")
            ids.append(self.account.id)
        self.state.disconnect_failures = {ids[0]: (grpc.StatusCode.NOT_FOUND, "TERMINAL_INSTANCE_NOT_FOUND: gone"), ids[1]: (grpc.StatusCode.UNAVAILABLE, ""),
                                          ids[2]: (grpc.StatusCode.PERMISSION_DENIED, "API_KEY_READ_ONLY: no")}
        with mock.patch.object(account_module, "_DISCONNECT_LIMIT", 1.0):
            self.assertEqual([ids[1], ids[2]], await self.account.disconnect_all())
        self.assertEqual((set(ids), (ids[1], ids[2])), (set(self.state.disconnected), self.account.connection_ids))
        self.state.disconnect_failures = {}
        self.assertEqual([], await self.account.disconnect_all())
        self.assertEqual([], await self.account.disconnect_all())

    async def test_disconnect_all_survives_a_short_outage(self):
        await self.account.connect("42", "grant-1")
        self.state.disconnect_failures = {self.account.id: (grpc.StatusCode.UNAVAILABLE, "")}
        asyncio.get_running_loop().call_later(1.2, self.state.disconnect_failures.clear)
        self.assertEqual([], await self.account.disconnect_all())
        self.assertEqual((), self.account.connection_ids)

    async def test_disconnect_works_in_a_task_that_is_cancelled(self):
        for how in ("disconnect", "disconnect_all"):
            for when in ("before", "meanwhile", "twice"):
                with self.subTest(how=how, when=when):
                    await self.account.connect("42", "grant-1")
                    self.state.disconnected, self.state.disconnect_delay = [], 0.2

                    async def work():
                        if when == "before":
                            asyncio.current_task().cancel()
                        await getattr(self.account, how)()
                    task = asyncio.ensure_future(work())
                    if when != "before":
                        for _ in range(1 if when == "meanwhile" else 2):
                            await asyncio.sleep(0.05)
                            task.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await task
                    self.assertEqual(([self.account.id], ()), (self.state.disconnected, self.account.connection_ids))

    async def test_disconnect_has_a_short_limit(self):
        await self.account.connect("42", "grant-1")
        self.state.disconnect_delay = 30
        with mock.patch.object(account_module, "_DISCONNECT_LIMIT", 0.3):
            self.assertEqual([self.account.id], await asyncio.wait_for(self.account.disconnect_all(), 15))


class OvertakeTests(FakeServiceTest):
    """A Disconnect must not overtake a Connect."""

    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.state.strict = True
        patch = mock.patch.object(account_module, "_SETTLE", 8.0)
        patch.start()
        self.addCleanup(patch.stop)

    async def test_a_stop_during_connect_leaves_nothing_open(self):
        self.state.connect_delay = 0.6
        for how in ("cancel", "time limit"):
            for trial in (False, True):
                with self.subTest(how=how, trial=trial):
                    self.state.trial_ids = trial
                    before = self.state.count("Connect")
                    limits = []

                    async def connect():
                        async with asyncio.timeout(None) as limit:
                            limits.append(limit)
                            await self.account.connect("42", "grant-1")
                    task = asyncio.ensure_future(connect())
                    while self.state.count("Connect") == before:  # until the service has it
                        await asyncio.sleep(0.01)
                    if how == "cancel":
                        task.cancel()
                    else:
                        limits[0].reschedule(asyncio.get_running_loop().time())
                    with self.assertRaises(asyncio.CancelledError if how == "cancel" else TimeoutError):
                        await task
                    self.assertEqual("", self.account.id)
                    self.assertEqual([], await self.account.disconnect_all())
                    self.assertEqual((before + 1, 0, set(), ()), (self.state.count("Connect"), self.state.connect_cancelled, self.state.open, self.account.connection_ids))
                    self.account._lost_connects.clear()

    async def test_disconnect_of_one_id_waits_for_its_connect(self):
        self.state.connect_delay = 0.6
        async with CTraderAccount("key-1", self.address, GUID) as account:
            task = asyncio.ensure_future(account.connect("42", "grant-1"))
            await asyncio.sleep(0.2)
            task.cancel()
            await account.disconnect()
            self.assertEqual((set(), (), 0), (self.state.open, account.connection_ids, self.state.connect_cancelled))

    async def test_not_found_after_an_unclear_connect_is_believed_only_after_a_while(self):
        clock = asyncio.get_running_loop().time
        for late in (0.9, None):
            self.state.connect_failure, self.state.late_open = (grpc.StatusCode.UNAVAILABLE, ""), late
            await self.refused(self.account.connect("42", "grant-1"))
            self.account._lost_connects.clear()
            started = clock()
            self.assertEqual([], await self.account.disconnect_all())
            took = clock() - started
            self.assertEqual((set(), ()), (self.state.open, self.account.connection_ids))
            self.assertTrue(0.8 < took < 7 if late else took >= 8, took)
        self.state.late_open = None  # a clear connection that is gone counts as closed at once
        await self.account.connect("42", "grant-1")
        self.state.open.clear()
        started = clock()
        self.assertEqual([], await self.account.disconnect_all())
        self.assertLess(clock() - started, 6)  # without the 8 s

    async def test_an_error_meanwhile_keeps_the_id(self):
        self.state.connect_failure = grpc.StatusCode.UNAVAILABLE, ""
        lost = (await self.refused(self.account.connect("42", "grant-1"))).connection_id
        asyncio.get_running_loop().call_later(0.7, self.state.disconnect_failures.update, {lost: (grpc.StatusCode.UNAVAILABLE, "")})
        with mock.patch.object(account_module, "_DISCONNECT_LIMIT", 1.5):
            self.assertEqual([lost], await self.account.disconnect_all())
        self.assertEqual((lost,), self.account.connection_ids)
        self.state.disconnect_failures = {}
        self.assertEqual([], await self.account.disconnect_all())
        self.assertEqual((), self.account.connection_ids)

    async def test_the_repeat_waits_for_the_connect_on_its_way(self):
        self.state.connect_delay = 0.5
        task = asyncio.ensure_future(self.account.connect("42", "grant-1"))
        await asyncio.sleep(0.2)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        await self.account.connect("42", "grant-1")
        self.assertEqual((2, 0, {self.account.id}), (self.state.count("Connect"), self.state.connect_cancelled, self.state.open))
        self.assertEqual([], await self.account.disconnect_all())
        self.assertEqual(set(), self.state.open)

    async def test_the_example_stopped_during_connect_leaves_nothing_open(self):
        self.state.connect_delay = 0.5
        sign_in = __import__("sign_in")
        env = {"CTRADER_ACCESS_TOKEN": "access", "CTRADER_ACCOUNT_NUMBER": "1001"}
        with mock.patch.dict(os.environ, env), contextlib.redirect_stdout(io.StringIO()):
            task = asyncio.ensure_future(sign_in.session(None, self.account))
            while not self.state.count("Connect"):
                await asyncio.sleep(0.01)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertEqual((set(), (), 0), (self.state.open, self.account.connection_ids, self.state.connect_cancelled))


class StopTests(FakeServiceTest):
    """Stopping wins: a cancel is never swallowed."""

    async def test_close_all_raises_with_the_results_so_far(self):
        real, sent = self.account.position_close, []

        async def slow_second(*args, **kwargs):
            sent.append(1)
            self.state.trade_delay = 5 if len(sent) == 2 else 0
            return await real(*args, **kwargs)
        self.state.opened, self.state.calls = [pb.Position(id="p3", symbol_id="7", quantity=dec(1))], {"OrderSend": 1}
        for how in ("cancel", "wait_for"):
            self.account.position_close, self.state.trade_delay, sent[:] = slow_second, 0, []
            if how == "cancel":
                task = asyncio.ensure_future(self.sugar.close_all())
                while len(sent) < 2:
                    await asyncio.sleep(0.01)
                await asyncio.sleep(0.2)
                task.cancel()
                e = await self.refused(task, TradeOutcomeUnknown)
            else:
                e = await self.refused(asyncio.wait_for(self.sugar.close_all(), 2), TradeOutcomeUnknown)
            self.assertTrue(e.stopped)
            self.assertEqual([("p1", True), ("p2", True), ("p3", False)], [(r.position_id, r.sent) for r in e.results])
            self.assertEqual((None, e), (e.results[0].error, e.results[1].error))

    async def test_a_stopped_loop_opens_nothing_more_even_if_it_swallows_errors(self):
        self.state.trade_delay = 0.3

        finished = []

        async def bot():
            while not finished:
                with contextlib.suppress(ApiException):
                    await self.sugar.close_all()
                with contextlib.suppress(ApiException):
                    await self.sugar.buy_market("EURUSD", 1)
        for operation in ("PositionClose", "OrderSend"):
            self.state.calls = {}
            task = asyncio.ensure_future(bot())
            while not self.state.count(operation) and not task.done():
                await asyncio.sleep(0.01)
            task.cancel()
            orders = self.state.count("OrderSend")
            await asyncio.wait((task,), timeout=5)
            finished.append(True)
            await asyncio.wait((task,), timeout=5)
            self.assertTrue(task.cancelled())
            finished.clear()
            self.assertEqual(orders, self.state.count("OrderSend"))

    async def test_after_a_time_limit_trading_goes_on_and_closing_always_works(self):
        self.state.trade_delay = 5.0
        await self.refused(asyncio.wait_for(self.sugar.buy_market("EURUSD", 1), 2), TradeOutcomeUnknown)
        self.state.trade_delay = 0
        self.assertEqual(pb.SUBMITTED, (await self.sugar.buy_market("EURUSD", 1)).state)

        async def stopped():
            try:
                await asyncio.sleep(60)
            finally:
                await self.sugar.close("p1")
        task = asyncio.ensure_future(stopped())
        await asyncio.sleep(0.05)
        task.cancel()
        await asyncio.wait((task,))
        self.assertEqual(1, self.state.count("PositionClose"))

    async def test_no_internal_error_hides_the_request_id(self):
        self.state.command_state = pb.SUBMITTED
        for how in ("close", "bug"):
            async with CTraderAccount("k", self.address) as account:
                service = CTraderService(account)
                task = asyncio.ensure_future(service.market_order_and_wait("EURUSD", "buy", 1, 10, poll_interval=0.05))
                self.state.calls.pop("GetCommand", None)
                while not self.state.count("GetCommand") and not task.done():
                    await asyncio.sleep(0.01)
                if how == "close":
                    await account.close()
                else:
                    account.get_command = None  # a mistake inside the helper
                e = await self.refused(task, TradeOutcomeUnknown)
                self.assertEqual((self.state.requests["OrderSend"].client_request_id, False), (e.client_request_id, e.stopped))

    async def test_exceptions_survive_copy_and_pickle(self):
        await self.sign_in()
        self.state.trade_failure = grpc.StatusCode.UNAVAILABLE
        lost = await self.refused(self.sugar.buy_market("EURUSD", 1), TradeOutcomeUnknown)
        lost.results = await self.service.positions()
        refusal = await self.refused(self.service.symbol("NOPE"))
        for error in (lost, refusal):
            for other in (copy.copy(error), pickle.loads(pickle.dumps(error))):
                self.assertEqual((type(error), str(error)), (type(other), str(other)))
                for field in ("code", "message", "status_code", "client_request_id", "connection_id") + (("operation", "stopped", "results") if error is lost else ()):
                    self.assertEqual(getattr(error, field), getattr(other, field), field)
        self.state.trade_failure = None
        command = await self.sugar.buy_market("EURUSD", 1)
        self.assertEqual(command, pickle.loads(pickle.dumps(command)))
        self.assertEqual(command.message, pickle.loads(pickle.dumps(command.message)))

    async def test_nothing_printed_shows_a_secret(self):
        await self.sign_in()
        command = await self.sugar.buy_market("EURUSD", 1)
        self.state.trade_failure = grpc.StatusCode.UNAVAILABLE
        lost = await self.refused(self.sugar.buy_market("EURUSD", 1), TradeOutcomeUnknown)
        stream = self.account.on_quotes(["7"])
        await stream.__anext__()
        for thing in (self.account, self.service, self.sugar, stream, lost, command, await self.refused(self.service.symbol("NOPE"))):
            for text in (repr(thing), str(thing), "%s" % (thing,)):
                for secret in (self.account.api_key, self.account.id, self.account.grant_id):
                    self.assertNotIn(secret, text)
        await stream.aclose()
        sign_in = CTraderSignIn("https://id.example/secret-url", "secret-state")
        self.assertNotIn("secret", repr(sign_in) + str(sign_in))
        with self.assertRaises(TypeError):
            vars(sign_in)
        # messages with secrets
        for message in (pb.AuthenticationRequest(access_token="secret-1", refresh_token="secret-2", email="secret-3", password="secret-4", server='a "quote"'),
                        pb.AuthenticationReply(grant_id="secret-5"), pb.ConnectRequest(grant_id="secret-6", account_id='a"b'), pb.ConnectionData(id="secret-7"),
                        pb.ConnectionReply(data=pb.ConnectionData(id="secret-8")), pb.ReconnectReply(data=pb.ReconnectData(id="secret-9"))):
            for text in (repr(message), str(message), "%s %r" % (message, message), f"{message}", repr([message])):
                self.assertNotIn("secret", text)
                self.assertIn("***", text)
        self.assertIn("EUR", str(pb.AccountSummaryReply(currency="EUR")))  # ordinary messages print as before
        # tools that dump whole objects
        for thing in (self.account, self.service, self.sugar):
            saved = pickle.dumps(thing)
            for secret in (self.account.api_key, self.account.id, self.account.grant_id):
                self.assertNotIn(secret.encode(), saved)
            with self.assertRaises(TypeError):
                pickle.loads(saved)
        self.assertNotIn(b"secret", pickle.dumps(sign_in))
        # loggers that write every field of an object as JSON
        for thing in (self.account, self.service, self.sugar, stream, stream._feed, lost, await self.refused(self.service.symbol("NOPE"))):
            text = json.dumps({k: repr(v) for k, v in vars(thing).items()})
            for secret in (self.account.api_key, self.account.id, self.account.grant_id):
                self.assertNotIn(secret, text, type(thing).__name__)
        self.assertEqual(self.account.id, lost.connection_id)


class UnclearStopTests(unittest.IsolatedAsyncioTestCase):
    """After an answer that proves nothing, a stop is "unknown", never just "stopped". No server and no clock: the stop comes at every step of the event loop."""

    FINAL = ("COMPLETED", "REJECTED", "EXPIRED_BEFORE_DISPATCH", "refused")
    KINDS = FINAL + ("SUBMITTED", "DISPATCHING", "EXECUTION_UNKNOWN", "lost")

    async def asyncSetUp(self):
        asyncio.get_running_loop().set_debug(False)  # thousands of tasks: the debug mode of the test loop makes them slow

    def fake_account(self, answers, hold=False):
        """An account whose calls are answered here, one step of the event loop after the other. ``sent``: request id and answer, None as long as there is none."""
        account, sent = CTraderAccount("k", "http://127.0.0.1:1", GUID), {}

        async def close():
            pass
        account._loop, account._channel = asyncio.get_running_loop(), types.SimpleNamespace(close=close)
        account._stubs = types.SimpleNamespace(trading=types.SimpleNamespace(), account=types.SimpleNamespace())

        def send(request, **kwargs):
            number = len(sent)
            sent[request.client_request_id] = None

            async def answer():
                for _ in range(3):
                    await asyncio.sleep(0)
                kind = answers[number]
                sent[request.client_request_id] = kind
                if hold:  # the next one has to wait before it may leave
                    account._switching[account.id] = asyncio.get_running_loop().create_future()
                if kind in ("lost", "refused"):
                    status = grpc.StatusCode.UNAVAILABLE if kind == "lost" else grpc.StatusCode.FAILED_PRECONDITION
                    raise grpc.aio.AioRpcError(status, grpc.aio.Metadata(), grpc.aio.Metadata(), "NOT_POSSIBLE: no")
                return pb.Command(operation="PositionClose", state=getattr(pb, kind), client_request_id=request.client_request_id, position_id="p1")
            return asyncio.ensure_future(answer())

        async def opened(*args, **kwargs):
            await asyncio.sleep(0)
            return pb.Snapshot(positions=[pb.Position(id=f"p{n}", symbol_id="7", side="buy", quantity=dec(1)) for n in (1, 2, 3)])
        account._stubs.trading.PositionClose = account._stubs.trading.OrderSend = send
        account._stubs.account.OpenedOrders = lambda request, **kwargs: asyncio.ensure_future(opened())
        return account, sent

    async def stop(self, make, account, how, step):
        """Runs it and stops it after so many steps. Returns the result or the exception, and whether the stop came in time."""
        closed = []

        async def run():
            try:
                return await make()
            finally:
                closed.append(account._closed)
        task, closing, in_time = asyncio.ensure_future(run()), None, False
        for _ in range(step):
            await asyncio.sleep(0)
        if how == "cancel":
            in_time = task.cancel()
        elif how == "close":
            closing = asyncio.ensure_future(account.close())
        await asyncio.wait((task,))
        in_time = in_time or closed == [True]
        if closing:
            await closing
        return (asyncio.CancelledError() if task.cancelled() else task.exception() or task.result()), in_time

    def check_close_all(self, got, in_time, how, sent):
        unclear = [i for i, kind in sent.items() if kind not in self.FINAL]
        if isinstance(got, TradeOutcomeUnknown):
            self.assertIn(got.client_request_id, sent)
            self.assertEqual(GUID, got.connection_id)
            if how != "close":
                self.assertTrue(got.stopped)
            results = got.results
            [named] = [r for r in results if r.client_request_id == got.client_request_id]
            self.assertTrue(isinstance(named.error, TradeOutcomeUnknown) or named.command.state not in (pb.COMPLETED, pb.REJECTED, pb.EXPIRED_BEFORE_DISPATCH), named)
        elif isinstance(got, list):
            self.assertFalse(in_time and (how == "cancel" or unclear or not sent), got)  # a stop is never swallowed
            results = got
        else:
            self.assertEqual([], unclear, "a plain stop, but this trade is not known")
            if how == "close":
                self.assertEqual(("ACCOUNT_CLOSED", {}), (got.code, sent))
            else:
                self.assertIsInstance(got, asyncio.CancelledError)
            return
        self.assertEqual(["p1", "p2", "p3"], [r.position_id for r in results])
        self.assertEqual(set(sent), {r.client_request_id for r in results if r.sent})  # sent: these and no others
        self.assertTrue(all(r.command is not None or r.error is not None for r in results if r.sent))

    async def test_close_all_stopped_at_every_step_after_every_answer(self):
        seen, runs = set(), []

        async def one(answers, how, step, hold):
            account, sent = self.fake_account(answers, hold)
            got, in_time = await self.stop(lambda: CTraderSugar(account).close_all(), account, how, step)
            with self.subTest(answers=answers, how=how, step=step, hold=hold):
                self.check_close_all(got, in_time, how, sent)
            seen.add((how, len(sent), type(got).__name__, in_time))
        for kind in self.KINDS:
            for place in range(3):
                answers = ["COMPLETED"] * 3
                answers[place] = kind
                for how in ("cancel", "close"):
                    for step in range(0, 34):
                        runs.append(one(answers, how, step, False))
        for kind in self.KINDS:
            for step in range(0, 34):
                runs.append(one([kind] * 3, "cancel", step, True))
        for start in range(0, len(runs), 200):
            await asyncio.gather(*runs[start:start + 200])
        for how in ("cancel", "close"):  # the steps reached every place: before the first close, during and after each one, after the end
            self.assertLessEqual({0, 1, 2, 3}, {count for h, count, _, in_time in seen if h == how and in_time})
            self.assertIn((how, 3, "list", False), seen)

    async def test_stopped_while_the_code_of_the_sdk_runs(self):
        """Ctrl+C can also come between two steps, while the task is running. It is then told at the next wait, if there is one."""
        answered, refused, plan = account_module._answered, account_module.is_refusal, {}

        def count():
            task = asyncio.current_task()
            if task in plan:
                plan[task] -= 1
                if plan[task] == 0:
                    task.cancel()

        def after_answer(reply):
            count()
            return answered(reply)

        def after_error(error):
            count()
            return refused(error)
        with mock.patch.object(account_module, "_answered", after_answer), mock.patch.object(account_module, "is_refusal", after_error):
            for number in (1, 2, 3):  # the market order. 1: after the positions before it, 2: after its answer, 3: after the positions behind it
                with self.subTest(number=number):
                    account, sent = self.fake_account(["SUBMITTED"])
                    service = CTraderService(account)

                    async def symbol(*args, **kwargs):
                        return pb.Instrument(id="7")

                    async def wait_for_result(command, *args, **kwargs):  # still not final when the time is over
                        return command
                    service.symbol, service.wait_for_result = symbol, wait_for_result

                    async def order():
                        plan[asyncio.current_task()] = number
                        return await service.market_order_and_wait("EURUSD", "buy", 1)
                    task = asyncio.ensure_future(order())
                    await asyncio.wait((task,))
                    if number == 1:
                        self.assertEqual((True, {}), (task.cancelled(), sent))
                    else:
                        self.assertFalse(task.cancelled())
                        self.assertIsInstance(task.exception(), TradeOutcomeUnknown)
                        self.assertEqual((list(sent), True), ([task.exception().client_request_id], task.exception().stopped))
                    await account.close()
            for kind in self.KINDS:
                for number in (1, 2, 3, 4):  # 1: after the list of positions, 2 to 4: after the first, second and third close
                    with self.subTest(kind=kind, number=number):
                        account, sent = self.fake_account([kind] * 3)

                        async def run():
                            plan[asyncio.current_task()] = number
                            return await CTraderSugar(account).close_all()
                        task = asyncio.ensure_future(run())
                        await asyncio.wait((task,))
                        got = asyncio.CancelledError() if task.cancelled() else task.exception() or task.result()
                        self.check_close_all(got, False, "inside", sent)
                        self.assertEqual(0 if number == 1 else 1 if kind in ("EXECUTION_UNKNOWN", "lost") else number - 1, len(sent))  # nothing more was sent
                        await account.close()

    async def test_a_stop_before_close_all_does_not_stop_the_closing(self):
        account, sent = self.fake_account(["SUBMITTED"] * 3)

        async def cleanup():
            try:
                await asyncio.get_running_loop().create_future()
            finally:
                results.extend(await CTraderSugar(account).close_all())
        results = []
        task = asyncio.ensure_future(cleanup())
        await asyncio.sleep(0)
        task.cancel()
        await asyncio.wait((task,))
        self.assertEqual((3, 3, True), (len(sent), len(results), task.cancelled()))
        await account.close()

    async def test_the_market_order_stopped_at_every_step_after_every_answer(self):
        seen, runs = set(), []

        async def one(kind, later, how, step):
            account, sent = self.fake_account([kind])
            service = CTraderService(account)

            async def symbol(*args, **kwargs):
                await asyncio.sleep(0)
                return pb.Instrument(id="7")

            async def get_command(operation, request_id, **kwargs):
                await asyncio.sleep(0)
                if later is None:
                    await asyncio.get_running_loop().create_future()
                return account_module.TradeCommand(pb.Command(operation="OrderSend", state=getattr(pb, later), client_request_id=request_id, position_id="p1"), GUID)
            service.symbol, account.get_command = symbol, get_command
            got, in_time = await self.stop(lambda: service.market_order_and_wait("EURUSD", "buy", 1, 60), account, how, step)
            with self.subTest(kind=kind, later=later, how=how, step=step):
                if isinstance(got, TradeOutcomeUnknown):
                    self.assertEqual((list(sent), GUID), ([got.client_request_id], got.connection_id))
                elif isinstance(got, asyncio.CancelledError) or getattr(got, "code", "") == "ACCOUNT_CLOSED":
                    self.assertEqual(([], how == "cancel"), ([k for k in sent.values() if k not in self.FINAL], isinstance(got, asyncio.CancelledError)))
                elif isinstance(got, ApiException):
                    self.assertEqual((["refused"], "NOT_POSSIBLE"), (list(sent.values()), got.code))
                else:
                    self.assertFalse(in_time and how == "cancel")
            seen.add((how, len(sent), type(got).__name__, in_time))
        for kind in self.KINDS:
            for later in ("COMPLETED", "REJECTED", None):
                if later is None and kind in self.FINAL:
                    continue
                for how in ("cancel", "close"):
                    for step in range(0, 34):
                        if not (later is None and how == "close"):  # close ends calls; this one is not one
                            runs.append(one(kind, later, how, step))
        for start in range(0, len(runs), 200):
            await asyncio.gather(*runs[start:start + 200])
        for how in ("cancel", "close"):
            self.assertLessEqual({0, 1}, {count for h, count, _, in_time in seen if h == how and in_time})
            self.assertIn((how, 1, "TradeResult", False), seen)

    async def test_a_stop_is_kept_while_a_call_that_is_too_late_is_ended(self):
        for what in ("close_all", "one close"):
            with self.subTest(what=what):
                account, sent = self.fake_account([])
                ended, opened = asyncio.Event(), account._stubs.account.OpenedOrders

                class Call(asyncio.Future):  # gRPC does not end it
                    def _cancel(self, details):
                        ended.set()

                def read(request, **kwargs):
                    account.call_timeout = 0.01  # for the close that comes next
                    return opened(request)
                account._stubs.trading.PositionClose, account._stubs.account.OpenedOrders = lambda request, **kwargs: Call(), read

                async def run():
                    if what == "close_all":
                        return await CTraderSugar(account).close_all()
                    account.call_timeout = 0.01
                    return await account.position_close(pb.ClosePositionRequest(position_id="p1", quantity=dec(1)))
                with mock.patch.object(account_module, "_GRACE", 0.0):
                    task = asyncio.ensure_future(run())
                    waiting = asyncio.ensure_future(ended.wait())
                    await asyncio.wait((task, waiting), return_when=asyncio.FIRST_COMPLETED)
                    task.cancel()
                    waiting.cancel()
                    await asyncio.wait((task,))
                self.assertIsInstance(task.exception(), TradeOutcomeUnknown)
                self.assertEqual((True, [True, False, False] if what == "close_all" else []), (task.exception().stopped, [r.sent for r in task.exception().results]))
                await account.close()


class NettingTests(FakeServiceTest):
    async def test_the_result_says_what_the_order_did(self):
        order = self.service.market_order_and_wait
        for before, side, units, after, is_new, filled in (
                (("buy", 0), "buy", 1000, ("buy", 1000), True, 1000), (("buy", 5000), "buy", 1000, ("buy", 6000), False, 1000), (("buy", 1000), "sell", 3000, ("sell", 2000), False, None),
                (("buy", 1000), "sell", 600, ("buy", 400), False, None)):
                # (somebody else trading at the same time: see the example test below)
            self.state.netting = before
            result = await order("EURUSD", side, units, poll_interval=0.01)
            self.assertEqual((after, "net", is_new, filled), (self.state.netting, result.position.id, result.is_new, result.filled))

    async def test_an_unknown_size_never_closes_everything(self):
        self.state.netting = ("sell", 5000)
        result = await self.service.market_order_and_wait("EURUSD", "buy", 1000, poll_interval=0.01)
        self.assertEqual((False, None), (result.is_new, result.filled))
        await self.refused(self.sugar.close(result.position.id, result.filled), TypeError)
        self.assertEqual(0, self.state.count("PositionClose"))
        await self.sugar.close(result.position.id, ALL)
        self.assertEqual("4000", self.state.requests["PositionClose"].quantity.value)

    async def test_an_older_position_that_is_gone_or_smaller_is_reported(self):
        for before, side, units, left in ((("buy", 1000), "sell", 1000, 0), (("buy", 1000), "sell", 400, 600), (("buy", 1000), "buy", 400, 1400)):
            self.state.netting = before
            result = await self.service.market_order_and_wait("EURUSD", side, units, 30, poll_interval=0.05)
            self.assertEqual((left, left < 1000), (self.state.netting[1], result.older_changed))
        match = self.service._match(pb.Command(), "sell", Decimal(1), {"old": ("buy", Decimal(5))}, [], "7")
        self.assertEqual((None, [], True), (match.position, match.candidates, match.older_changed))
        match = self.service._match(pb.Command(), "sell", Decimal(1), {"old": ("buy", Decimal(5))}, [pb.Position(id="old", symbol_id="7", side="buy", quantity=dec(5))], "7")
        self.assertEqual((None, [], False), (match.position, match.candidates, match.older_changed))

    async def test_the_example_does_not_start_with_an_open_position(self):
        self.state.netting = ("buy", 5000)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            await __import__("trading").run(self.account)
        self.assertIn("Nothing was sent", out.getvalue())
        self.assertEqual((0, 0, 0), tuple(self.state.count(n) for n in ("OrderSend", "PositionClose", "PositionModify")))

    async def test_the_example_leaves_units_that_were_added_later(self):
        self.state.netting, real = ("buy", 0), CTraderAccount.position_modify

        async def somebody_adds(account, *args, **kwargs):
            answer = await real(account, *args, **kwargs)
            self.state.netting = ("buy", 6000)
            return answer
        with mock.patch.object(CTraderAccount, "position_modify", somebody_adds), contextlib.redirect_stdout(io.StringIO()):
            await __import__("trading").run(self.account)
        self.assertEqual("1000", self.state.requests["PositionClose"].quantity.value)

    async def test_the_example_closes_only_its_own_units(self):
        self.state.netting, real = ("buy", 0), fake.Trading.OrderSend

        async def somebody_else_first(servicer, request, context):
            self.state.netting = ("buy", 5000)
            return await real(servicer, request, context)
        self.state.trade_state = pb.COMPLETED
        with mock.patch.object(fake.Trading, "OrderSend", somebody_else_first):
            server, address = await fake.start(self.state)
            out = io.StringIO()
            async with CTraderAccount("k", address) as account:
                with contextlib.redirect_stdout(out):
                    await __import__("trading").run(account)
            await server.stop(None)
        self.assertNotIn("PositionModify", self.state.calls)
        self.assertLessEqual(int(self.state.requests["PositionClose"].quantity.value) if "PositionClose" in self.state.requests else 0, 1000)
        self.assertIn("WARNING: position net may still be open", out.getvalue())


class RequestIdTests(FakeServiceTest):
    async def test_one_request_id_on_two_connections(self):
        await self.sign_in()
        first_id = self.account.id
        first = await self.service.order("EURUSD", "buy", "limit", 1, 1, client_request_id="signal-1")
        await self.account.connect("43")
        second = await self.service.order("EURUSD", "buy", "market", 1, client_request_id="signal-1")
        self.assertEqual((first_id, self.account.id), (first.connection_id, second.connection_id))
        for command, connection in ((first, first_id), (second, self.account.id)):
            await self.service.resolve_outcome(command, 2)
            stored = await self.account.get_command("OrderSend", "signal-1", connection_id=connection)
            self.assertEqual(connection, stored.connection_id)
        # the first is a resting limit order, the second is not: the types are not mixed up
        self.state.calls = {}
        self.assertEqual(pb.SUBMITTED, (await self.service.wait_for_result(first)).state)
        self.assertEqual({}, self.state.calls)
        for unclear in (lambda: self.service.wait_for("OrderSend", "signal-1"), lambda: self.service.wait_for_result(second.message), lambda: self.service.resolve_outcome(second.message)):
            with self.assertRaises(ApiException) as caught:
                await unclear()
            self.assertEqual(("AMBIGUOUS_REQUEST_ID", "signal-1"), (caught.exception.code, caught.exception.client_request_id))
        await self.service.wait_for("OrderSend", "signal-1", connection_id=self.account.id)
        self.assertEqual(self.account.id, self.state.metadata["GetCommand"]["id"])


README_RUNNER = """
import asyncio, os, re, signal, sys, threading, time
began = time.monotonic()
def step(text):
    print("STEP %.2f %s" % (time.monotonic() - began, text), file=sys.stderr, flush=True)
signal.signal(signal.SIGINT, signal.default_int_handler)  # as in a terminal, also when the tests run in the background
from MetaRpcCTrader import CTraderAccount
CTraderAccount.DEFAULT_SERVER = sys.argv[2]
def ctrl_c():
    sys.stdin.readline()  # the test says when
    step("signal raised")
    signal.raise_signal(signal.SIGINT)
real = asyncio.run
def run(coroutine):
    async def main():
        step("main started")
        try:
            return await coroutine
        finally:
            step("main ended by " + type(sys.exc_info()[1]).__name__)
    if os.name == "nt":  # no other process can send Ctrl+C to this one alone; asyncio on Windows notices a signal of a side thread
        threading.Thread(target=ctrl_c, daemon=True).start()
    try:
        return real(main())
    finally:
        step("asyncio.run ended")
asyncio.run = run
text = open(sys.argv[1], encoding="utf-8").read()
exec(compile(re.search(r"```python\\n(.*?)```", text, re.S).group(1), "README.md", "exec"), {"__name__": "__main__"})
step("the program is over")
"""


class QuickStartTests(unittest.TestCase):
    def test_ctrl_c_while_waiting_for_the_sign_in_ends_quietly(self):
        """The code of the README, stopped while the sign-in has not answered yet. With nothing connected it must be over at once."""
        with open(os.path.join(fake.ROOT, "README.md"), encoding="utf-8") as f:
            if "asyncio.run(main())" not in f.read():
                self.fail("no quick start in the README")
        waiting = threading.Event()
        handler = type("Handler", (PendingForEver,), {"waiting": waiting})
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        port, stop = server.server_port, lambda: (server.shutdown(), server.server_close())
        env = dict(os.environ, TRADELOCKER_EMAIL="a@example.com", TRADELOCKER_PASSWORD="x", TRADELOCKER_SERVER="S", PYTHONIOENCODING="utf-8", PYTHONUNBUFFERED="1")
        if not os.environ.get("MRPC_TEST_INSTALLED"):
            env["PYTHONPATH"] = os.path.join(fake.ROOT, "package")
        began = time.monotonic()
        program = subprocess.Popen([sys.executable, "-c", README_RUNNER, os.path.join(fake.ROOT, "README.md"), "http://127.0.0.1:%d" % port],
                                   stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8", env=env)
        try:
            reached = waiting.wait(60)
            asked = time.monotonic()
            if reached and os.name == "nt":
                program.stdin.write("now\n")
                program.stdin.flush()
            elif reached:
                # A real signal from outside, as a terminal sends it: Linux and macOS give it to the main thread. A signal raised in a side thread
                # would wait there until something else wakes asyncio, for example the 20 s connect limit of gRPC.
                program.send_signal(signal.SIGINT)
            try:
                out, err = program.communicate(timeout=60)
            except subprocess.TimeoutExpired:
                program.kill()
                out, err = program.communicate()
            ended = time.monotonic()
        finally:
            if program.poll() is None:
                program.kill()
            stop()
        report = ("\nthe sign-in was %s after %.2f s, Ctrl+C was sent then, the program ended %.2f s later with exit code %s\n--- its output\n%s\n--- its errors and steps\n%s"
                  % ("waiting" if reached else "NOT reached", asked - began, ended - asked, program.returncode, out, err))
        self.assertTrue(reached, report)
        self.assertIn("Stopped.", out, report)
        self.assertNotIn("Traceback", err, report)
        self.assertEqual(0, program.returncode, report)
        self.assertLess(ended - asked, 6, report)  # about 0.1 s here; the known faults take 10 s and more
        self.assertIn("https://id.example/x", out, report)


class PendingForEver(http.server.BaseHTTPRequestHandler):
    """A sign-in that never finishes."""

    waiting = None

    def answer(self):
        begin = self.path == "/OAuth/Begin"
        if not begin:
            self.waiting.set()
        text = b'{"authorizeUrl":"https://id.example/x","state":"s"}' if begin else b'{"error":{"reason":"OAUTH_PENDING","message":"wait"}}'
        self.send_response(200 if begin else 422)
        self.send_header("Content-Length", str(len(text)))
        self.end_headers()
        self.wfile.write(text)

    do_GET = do_POST = answer

    def log_message(self, *_):
        pass


OPEN_LOOPS = []


class LoopTests(unittest.TestCase):
    def setUp(self):
        self.state = None
        self.ready, self.done = threading.Event(), threading.Event()
        # This loop is left open on purpose. If gRPC still has an event for a loop that is closed, its background thread dies (a fault of grpcio),
        # and every later test of this process would hang.
        loop = asyncio.new_event_loop()
        OPEN_LOOPS.append(loop)
        self.thread = threading.Thread(target=lambda: loop.run_until_complete(self.serve()))
        self.thread.start()
        self.assertTrue(self.ready.wait(60))

    def tearDown(self):
        self.done.set()
        self.thread.join(30)

    async def serve(self):
        self.state = fake.State()
        server, self.address = await fake.start(self.state)
        self.ready.set()
        while not self.done.is_set():
            await asyncio.sleep(0.02)
        await server.stop(None)
        await asyncio.sleep(0.2)  # gRPC delivers its last events before this loop closes

    def test_a_second_run_works(self):
        account = CTraderAccount("k", self.address)
        asyncio.run(account.connect("42", "grant-1"))
        self.assertEqual(Decimal("10000.12345678"), asyncio.run(CTraderService(account).balance()))
        self.assertEqual(pb.SUBMITTED, asyncio.run(CTraderSugar(account).buy_market("EURUSD", 1)).state)
        self.assertEqual([], asyncio.run(account.disconnect_all()))
        asyncio.run(account.close())
        self.assertEqual(1, self.state.count("OrderSend"))

    def test_a_dead_grpc_thread_is_noticed(self):
        async def main():
            async with CTraderAccount("k", self.address) as account:
                await account.account_summary()
                real = threading.enumerate
                with mock.patch.object(threading, "enumerate", lambda: [t for t in real() if "_poll_wrapper" not in t.name]):
                    async with CTraderAccount("k", self.address) as other:
                        for call in (trades(other)["OrderSend"](), other.account_summary()):
                            try:
                                await call
                            except ApiException as error:
                                self.assertEqual("GRPC_STOPPED", error.code)
                            else:
                                self.fail("it was sent")
        asyncio.run(main())
        self.assertEqual(0, self.state.count("OrderSend"))

    def test_two_real_ctrl_c_still_disconnect(self):
        account = CTraderAccount("k", self.address)
        self.state.disconnect_delay = 0.6

        async def main():
            await account.connect("42", "grant-1")
            for wait in (0.2, 0.5):
                asyncio.get_running_loop().call_later(wait, signal.raise_signal, signal.SIGINT)
            try:
                await asyncio.sleep(60)
            finally:
                await account.disconnect_all()
        with self.assertRaises(KeyboardInterrupt):
            asyncio.run(main())
        self.assertEqual((), account.connection_ids)
        self.assertIn(account.id, self.state.disconnected)

    def test_another_running_loop_is_refused_before_anything_is_sent(self):
        account = CTraderAccount("k", self.address)

        async def main():
            await account.connect("42", "grant-1")
            seen = []

            def other():
                for call in (lambda: account.disconnect(), lambda: trades(account)["OrderSend"](), lambda: account.account_summary(), lambda: account.disconnect_all()):
                    try:
                        seen.append(asyncio.run(self.wrap(call)))
                    except ApiException as error:
                        seen.append(error.code)
            await asyncio.to_thread(other)
            await account.close()
            return seen
        seen = asyncio.run(main())
        self.assertEqual(["WRONG_EVENT_LOOP"] * 3 + [[account.id]], seen)
        self.assertEqual((0, 0), (self.state.count("Disconnect"), self.state.count("OrderSend")))

    @staticmethod
    async def wrap(call):
        return await call()


class ValueTests(unittest.TestCase):
    def test_time_limits_are_checked(self):
        for bad in (0, -1, float("inf"), float("nan"), 86_401, 10 ** 12):
            for name in ("call_timeout", "stream_silence_timeout"):
                with self.assertRaises(ValueError):
                    CTraderAccount("k", **{name: bad})
                with self.assertRaises(ValueError):
                    setattr(CTraderAccount("k"), name, bad)
        for bad in ("5", None, True):
            with self.assertRaises(TypeError):
                CTraderAccount("k", call_timeout=bad)

    def test_reasons(self):
        for detail, reason in (("A_B: text", "A_B"), ("REAUTHENTICATION_REQUIRED", "REAUTHENTICATION_REQUIRED"), ("HTTP_401", "HTTP_401"), ("RATE_LIMITED", "RATE_LIMITED"),
                               ("AB: x", None), ("Two words", None), ("two_words", None), ("A B: x", None), ("", None), ("ABC\n", None), ("ABC: a\nb", "ABC")):
            self.assertEqual(reason, reason_of(detail), detail)

    def test_decimals_are_exact(self):
        for given, expected in ((Decimal("1000.50"), "1000.5"), (Decimal("1E+3"), "1000"), (Decimal("0.00001"), "0.00001"), (1000, "1000"),
                                (Decimal("-0.0"), "0"), (Decimal("1234567890123456789012345678901.23"), "1234567890123456789012345678901.23")):
            self.assertEqual(expected, dec(given).value)
        for bad in (1.5, "1", True, None):
            with self.assertRaises(TypeError):
                dec(bad)
        for bad in (Decimal("NaN"), Decimal("Infinity")):
            with self.assertRaises(ValueError):
                dec(bad)

    def test_a_missing_value_is_none_not_zero(self):
        self.assertIsNone(to_decimal(None))
        self.assertIsNone(to_decimal(pb.AccountSummaryReply().equity))
        self.assertEqual(Decimal("0"), to_decimal(pb.DecimalValue(value="0")))
        for bad in ("abc", "NaN"):
            with self.assertRaises(ValueError):
                to_decimal(pb.DecimalValue(value=bad))


class ExampleTests(FakeServiceTest):
    """The examples run from start to end against the fake service."""

    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.state.no_eurusd = True

    async def run_example(self, name):
        await self.sign_in()
        module = __import__(name)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            await (module.run(self.account, seconds=1.0) if name == "streaming" else module.run(self.account))
        return out.getvalue()

    async def test_quickstart(self):
        self.assertIn("10000.12345678", await self.run_example("quickstart"))

    async def test_streaming(self):
        self.assertIn("stream ended", await self.run_example("streaming"))

    async def test_low_level(self):
        self.assertIn("fake", await self.run_example("low_level"))

    async def test_trading_closes_what_it_opened(self):
        self.state.trade_state = pb.COMPLETED
        out = await self.run_example("trading")
        self.assertIn("close: COMPLETED", out)
        self.assertIn("the position is closed", out)
        self.assertEqual("p9", self.state.requests["PositionClose"].position_id)

    async def test_trading_waits_for_a_submitted_order(self):
        self.state.command_states, self.state.command_position = [pb.SUBMITTED], "p9"
        self.assertIn("the position is closed", await self.run_example("trading"))

    async def test_trading_warns_when_no_position_is_found(self):
        self.state.opened = []
        self.assertIn("WARNING: a position may still be open", await self.run_example("trading"))

    async def test_trading_closes_or_warns_after_every_failure(self):
        refused, down = (grpc.StatusCode.FAILED_PRECONDITION, "RATE_LIMITED"), (grpc.StatusCode.UNAVAILABLE, "")
        real = CTraderAccount.position_modify
        sleep = asyncio.sleep
        for name, closed in (("protect refused", True), ("protect lost", True), ("close refused", False), ("close lost, still open", False), ("reads fail before the close", False)):
            with self.subTest(failure=name):
                self.state.command_position, self.state.calls, self.state.close_failures, self.state.read_failures = "p9", {}, [], []

                async def modify(account, *args, **kwargs):
                    if name == "reads fail before the close":
                        self.state.read_failures = [down] * 500
                    if name.startswith("protect"):
                        self.state.trade_failure, self.state.trade_detail = refused if name == "protect refused" else down
                    try:
                        return await real(account, *args, **kwargs)
                    finally:
                        self.state.trade_failure = None
                if name.startswith("close"):
                    self.state.close_failures = [refused if name == "close refused" else down]
                with mock.patch.object(CTraderAccount, "position_modify", modify), mock.patch.object(asyncio, "sleep", lambda s, *a: sleep(min(s, 0.01))):
                    if "still open" in name or name == "close refused":
                        with mock.patch.object(fake.Account, "OpenedOrders", fake.Account.OpenedOrders):
                            self.state.opened = None
                            out = await self.example_with_open_position()
                    else:
                        out = await self.run_example("trading")
                self.assertEqual(1, self.state.count("OrderSend"))
                self.assertLessEqual(self.state.count("PositionClose"), 1)
                self.assertIn("the position is closed" if closed else "WARNING: position p9 may still be open", out)

    async def example_with_open_position(self):
        """The close does not work: the position stays in the list."""
        real = fake.State.saw

        async def saw(state, method, request, context):
            await real(state, method, request, context)
            if method == "OpenedOrders" and "PositionClose" in state.requests:
                state.requests["PositionClose"].position_id = "other"
        with mock.patch.object(fake.State, "saw", saw):
            return await self.run_example("trading")

    async def test_trading_stopped_before_the_buy_sends_nothing(self):
        for slow in ("symbols_delay", "read_delay"):
            for after in (0.1, 0.5, 0.75):
                self.state.symbols_delay = self.state.read_delay = 0.0
                setattr(self.state, slow, 0.4)
                with contextlib.redirect_stdout(io.StringIO()):
                    task = asyncio.ensure_future(__import__("trading").run(self.account))
                    await asyncio.sleep(after if slow == "read_delay" else after / 2)
                    sent = self.state.count("OrderSend")
                    task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await task
                self.assertEqual((0, 0), (sent, self.state.count("OrderSend")))

    async def test_trading_cleans_up_when_its_output_is_gone(self):
        class Gone(io.StringIO):
            def write(self, text):
                raise BrokenPipeError()
        self.state.command_position = "p9"
        with contextlib.redirect_stdout(Gone()), contextlib.redirect_stderr(Gone()):
            await __import__("trading").run(self.account)
        self.assertEqual((1, 1), (self.state.count("OrderSend"), self.state.count("PositionClose")))
        self.state.opened, self.state.calls, warnings = [], {}, io.StringIO()
        with contextlib.redirect_stdout(Gone()), contextlib.redirect_stderr(warnings):
            await __import__("trading").run(self.account)
        self.assertIn("WARNING: a position may still be open", warnings.getvalue())

    async def test_the_examples_stop_on_every_signal(self):
        sign_in = __import__("sign_in")
        installed, real = [], signal.signal
        with mock.patch.object(signal, "signal", lambda n, h: (installed.append(n), real(n, h))[1]), mock.patch.object(sign_in, "session", mock.AsyncMock()):
            await sign_in._main(None)
        for name in ("SIGINT", "SIGTERM", "SIGHUP", "SIGBREAK"):
            if hasattr(signal, name):
                self.assertIn(getattr(signal, name), installed)

    async def test_trading_stopped_while_protecting_closes_the_position(self):
        self.state.command_position, real = "p9", CTraderAccount.position_modify
        tasks = []

        async def stopped(account, *args, **kwargs):
            self.state.trade_delay = 0.5
            asyncio.get_running_loop().call_later(0.1, lambda: (setattr(self.state, "trade_delay", 0), tasks[0].cancel()))
            return await real(account, *args, **kwargs)
        out = io.StringIO()
        with mock.patch.object(CTraderAccount, "position_modify", stopped), contextlib.redirect_stdout(out):
            tasks.append(asyncio.ensure_future(__import__("trading").run(self.account)))
            with self.assertRaises((asyncio.CancelledError, TradeOutcomeUnknown)):
                await tasks[0]
        self.assertEqual(1, self.state.count("PositionClose"))
        self.assertIn("the position is closed", out.getvalue())

    async def test_the_examples_disconnect_also_after_an_error(self):
        sign_in = __import__("sign_in")

        async def broken(account):
            raise RuntimeError("example failed")
        env = {"CTRADER_ACCESS_TOKEN": "access", "CTRADER_ACCOUNT_NUMBER": "1001"}
        with mock.patch.dict(os.environ, env), contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaises(RuntimeError):
                await sign_in.session(broken, self.account)
            self.assertEqual((1, ()), (self.state.count("Disconnect"), self.account.connection_ids))

            async def endless(account):
                await asyncio.sleep(60)
            task = asyncio.ensure_future(sign_in.session(endless, self.account))
            while not self.account.connection_ids:
                await asyncio.sleep(0.01)
            await asyncio.sleep(0.1)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertEqual((2, ()), (self.state.count("Disconnect"), self.account.connection_ids))
            self.state.calls["Disconnect"] = 1
            self.assertEqual("", self.state.requests["Authenticate"].refresh_token)
            self.state.connect_failure = grpc.StatusCode.UNAVAILABLE, ""
            with self.assertRaises(ApiException):
                await sign_in.session(broken, self.account)
            self.assertEqual((2, ()), (self.state.count("Disconnect"), self.account.connection_ids))
            for accounts in ([], [pb.ProviderAccount(account_number="1001", live=True)], [pb.ProviderAccount(account_number="7")]):
                with self.assertRaises(SystemExit):
                    await sign_in.choose(accounts)

    async def test_trading_after_a_lost_answer_touches_only_its_own_position(self):
        self.state.trade_failure = grpc.StatusCode.UNAVAILABLE
        for position_id, size, closed in (("", 1000, False), ("other", 1000, False), ("p9", 5000, False), ("p9", 1000, True)):
            with self.subTest(position=position_id, size=size):
                self.state.calls, self.state.command_position = {}, position_id
                self.state.opened = [pb.Position(id="p9", symbol_id="7", side="buy", quantity=dec(size))]
                real = fake.Trading.OrderSend

                async def lost_then_fine(servicer, request, context):
                    try:
                        return await real(servicer, request, context)
                    finally:
                        self.state.trade_failure = None
                with mock.patch.object(CTraderService, "market_order_and_wait", self.loses):
                    out = io.StringIO()
                    with contextlib.redirect_stdout(out), contextlib.suppress(TradeOutcomeUnknown):
                        await __import__("trading").run(self.account)
                self.assertEqual((1 if closed else 0, 0), (self.state.count("PositionClose"), self.state.count("PositionModify")))
                if not closed:
                    self.assertIn("WARNING: a position may still be open", out.getvalue())
                self.assertIsNotNone(lost_then_fine)

    async def loses(self, *args, **kwargs):
        self.state.calls["OrderSend"] = 1
        self.state.trade_failure = None
        raise TradeOutcomeUnknown("OrderSend", "request-1", self.account.id, grpc.StatusCode.UNAVAILABLE)

    async def test_a_hard_stop_warns_first_and_is_quick(self):
        sign_in, trading, events = __import__("sign_in"), __import__("trading"), []

        def say(text, file=None):
            events.append(text)
        env = {"CTRADER_ACCESS_TOKEN": "access", "CTRADER_ACCOUNT_NUMBER": "1001"}
        self.state.command_position = "p9"
        real_modify, real_close, real_disconnect = CTraderAccount.position_modify, CTraderAccount.position_close, CTraderAccount.disconnect_all

        async def modify(account, *args, **kwargs):
            asyncio.get_running_loop().call_later(0.1, signal.raise_signal, signal.SIGTERM)
            self.state.trade_delay = 0.5
            return await real_modify(account, *args, **kwargs)

        async def close(account, *args, **kwargs):
            events.append("close")
            self.state.trade_delay = 60 if slow else 0
            return await real_close(account, *args, **kwargs)

        async def disconnect(account):
            events.append("disconnect")
            return await real_disconnect(account)
        for slow in (False, True):
            self.state.disconnect_delay, self.state.calls, events[:] = (60 if slow else 0), {}, []
            loop = asyncio.get_running_loop()
            with mock.patch.dict(os.environ, env), mock.patch.object(CTraderAccount, "DEFAULT_SERVER", self.address), mock.patch.object(CTraderAccount, "position_modify", modify), \
                    mock.patch.object(CTraderAccount, "position_close", close), mock.patch.object(CTraderAccount, "disconnect_all", disconnect), mock.patch.object(sign_in, "HARD_LIMIT", 1.5), \
                    mock.patch.object(sign_in, "say", say), mock.patch.object(trading, "say", say):
                started = loop.time()
                with self.assertRaises((asyncio.CancelledError, TradeOutcomeUnknown)):
                    await asyncio.wait_for(asyncio.ensure_future(sign_in._main(trading.run)), 20)
            took = loop.time() - started
            texts = [e for e in events if "WARNING" in e or e in ("close", "disconnect")]
            self.assertIn("position p9 may still be open", texts[0])
            self.assertIn("connection may still be open", texts[1])
            self.assertEqual(["close", "disconnect"], texts[2:4])
            self.assertEqual(1, self.state.count("PositionClose"))
            self.assertLess(took, 15, events)  # the server would need 60 s
        self.state.trade_delay = self.state.disconnect_delay = 0
        self.assertEqual(1, self.state.count("OrderSend"))

    async def test_trading_does_not_send_a_lost_order_again(self):
        self.state.trade_failure = grpc.StatusCode.UNAVAILABLE
        self.state.command_failures = [(grpc.StatusCode.NOT_FOUND, "Command not found.")] * 99
        self.state.opened = []
        with self.assertRaises(TradeOutcomeUnknown):
            buffer = io.StringIO()
            with contextlib.redirect_stdout(buffer):
                await self.sign_in()
                await __import__("trading").run(self.account)
        out = buffer.getvalue()
        self.assertIn("outcome: no record", out)
        self.assertIn("WARNING: a position may still be open", out)
        self.assertEqual((1, 0), (self.state.count("OrderSend"), self.state.count("PositionClose")))


class Rest:
    """A fake REST transport."""

    def __init__(self, *answers):
        self.answers, self.seen, self.keys, self.bodies = list(answers), [], [], []

    async def __call__(self, method, url, headers, body, limit):
        self.seen.append((method, url))
        self.keys.append(headers["APIKey"])
        self.bodies.append(body)
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer


PENDING = (422, '{"error":{"reason":"OAUTH_PENDING","message":"wait"}}')


class BrowserSignInTests(FakeServiceTest):
    async def test_browser_sign_in_waits_for_the_person_and_returns_the_accounts(self):
        rest = Rest((200, '{"authorizeUrl":"https://id.example/x","state":"s1"}'), PENDING,
                    (200, '{"grantId":"g9","accounts":[{"accountId":"5","accountNumber":"77","name":"B","currency":"EUR","live":false}]}'))
        sign_in = await self.account.begin_browser_sign_in(rest)
        self.assertEqual("https://id.example/x", sign_in.authorize_url)
        self.assertNotIn("s1", repr(sign_in))
        accounts = await self.account.complete_browser_sign_in(sign_in, poll_interval=0.001, transport=rest)
        self.assertEqual(["5"], [a.account_id for a in accounts])
        self.assertEqual("g9", self.account.grant_id)
        self.assertEqual([("POST", self.address + "/OAuth/Begin"), ("GET", self.address + "/OAuth/Result?state=s1"), ("GET", self.address + "/OAuth/Result?state=s1")], rest.seen)
        self.assertEqual({"key-1"}, set(rest.keys))
        self.assertEqual(b'{"returnUrl": "https://mrpc.pro/my"}', rest.bodies[0])

    async def test_a_refused_browser_sign_in_keeps_the_reason(self):
        rest = Rest((400, '{"error":{"reason":"OAUTH_ACCESS_DENIED","message":"no"}}'), (500, "<html>"))
        sign_in = CTraderSignIn("", "s")
        self.assertEqual("OAUTH_ACCESS_DENIED", (await self.refused(self.account.complete_browser_sign_in(sign_in, transport=rest))).code)
        self.assertEqual("HTTP_500", (await self.refused(self.account.complete_browser_sign_in(sign_in, transport=rest))).code)
        self.assertEqual("", self.account.grant_id)

    async def test_browser_sign_in_survives_short_errors(self):
        down = ApiException("UNAVAILABLE", "no network", grpc.StatusCode.UNAVAILABLE)
        done = (200, '{"grantId":"g9","accounts":[]}')
        rest = Rest(PENDING, down, (429, ""), (502, "<html>"), (503, '{"error":{"reason":"SERVICE_STARTING"}}'), (504, ""),
                    (429, '{"error":{"reason":"OAUTH_RATE_LIMITED"}}'), done)
        self.assertEqual([], await self.account.complete_browser_sign_in(CTraderSignIn("", "s"), poll_interval=0.001, transport=rest))
        self.assertEqual(("g9", 8), (self.account.grant_id, len(rest.seen)))
        for code in ("OAUTH_STATE_EXPIRED", "OAUTH_STATE_INVALID", "OAUTH_EXCHANGE_FAILED", "OAUTH_AUTHENTICATE_FAILED", "OAUTH_NOT_CONFIGURED"):
            rest = Rest((503, '{"error":{"reason":"%s"}}' % code))
            self.assertEqual(code, (await self.refused(self.account.complete_browser_sign_in(CTraderSignIn("", "s"), transport=rest))).code)
        self.assertEqual("UNAVAILABLE", (await self.refused(self.account.complete_browser_sign_in(CTraderSignIn("", "s"), 0, transport=Rest(down)))).code)
        for bad in ((200, "{}"), (200, '{"grantId":""}')):
            self.assertEqual("OAUTH_RESULT_INVALID", (await self.refused(self.account.complete_browser_sign_in(CTraderSignIn("", "s"), transport=Rest(bad)))).code)
        for bad in ((200, '{"authorizeUrl":"http://id.example/x","state":"s"}'), (200, '{"authorizeUrl":"https://id.example/x"}')):
            self.assertEqual("OAUTH_RESULT_INVALID", (await self.refused(self.account.begin_browser_sign_in(Rest(bad)))).code)
        # the same sign-in may be used again after an error
        sign_in = CTraderSignIn("", "s")
        await self.refused(self.account.complete_browser_sign_in(sign_in, 0, transport=Rest((503, ""))))
        self.assertEqual([], await self.account.complete_browser_sign_in(sign_in, transport=Rest(done)))

    async def test_a_body_that_never_ends_does_not_stretch_the_wait(self):
        async def drip(reader, writer):
            with contextlib.suppress(ConnectionError):
                await reader.readuntil(b"\r\n\r\n")
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 100000\r\n\r\n")
                while True:
                    writer.write(b" ")
                    await writer.drain()
                    await asyncio.sleep(0.1)
        server = await asyncio.start_server(drip, "127.0.0.1", 0)
        async with CTraderAccount("key-1", "http://127.0.0.1:%d" % server.sockets[0].getsockname()[1], call_timeout=1.0) as account:
            started = asyncio.get_running_loop().time()
            self.assertEqual("UNAVAILABLE", (await self.refused(account.begin_browser_sign_in())).code)
            self.assertEqual("UNAVAILABLE", (await self.refused(account.complete_browser_sign_in(CTraderSignIn("", "s"), 1, poll_interval=0.5))).code)
            self.assertLess(asyncio.get_running_loop().time() - started, 20)  # each body would need an hour and more
        server.close()

    async def test_a_server_that_never_answers_does_not_stretch_the_wait(self):
        async with Proxy("http://127.0.0.1:%s" % self.address.split(":")[-1]) as proxy:
            proxy.frozen = True
            async with CTraderAccount("key-1", proxy.address) as account:
                started = asyncio.get_running_loop().time()
                self.assertEqual("UNAVAILABLE", (await self.refused(account.complete_browser_sign_in(CTraderSignIn("", "s"), 1.5, poll_interval=0.2))).code)
                self.assertLess(asyncio.get_running_loop().time() - started, 15)  # call_timeout is 30 s

    async def test_browser_sign_in_gives_up_after_the_timeout(self):
        e = await self.refused(self.account.complete_browser_sign_in(CTraderSignIn("", "s"), 0, transport=Rest(PENDING)))
        self.assertEqual("OAUTH_PENDING", e.code)

    async def test_the_real_rest_transport(self):
        seen = []

        class Handler(http.server.BaseHTTPRequestHandler):
            def answer(self):
                body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                seen.append((self.command, self.path, self.headers["APIKey"], self.headers["Content-Type"], body))
                if self.path == "/OAuth/Begin":
                    status, text = 200, b'{"authorizeUrl":"https://u","state":"a b"}'
                elif "elsewhere" in self.path:
                    status, text = 302, b""
                else:
                    status, text = 422, PENDING[1].encode()
                self.send_response(status)
                if status == 302:
                    self.send_header("Location", "/stolen")
                self.send_header("Content-Length", str(len(text)))
                self.end_headers()
                self.wfile.write(text)

            do_GET = do_POST = answer

            def log_message(self, *_):
                pass

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            async with CTraderAccount("key-1", f"http://127.0.0.1:{server.server_port}") as account:
                sign_in = await account.begin_browser_sign_in()
                self.assertEqual("OAUTH_PENDING", (await self.refused(account.complete_browser_sign_in(sign_in, 0))).code)
                moved = await self.refused(account.complete_browser_sign_in(CTraderSignIn("", "elsewhere"), 0))
                self.assertEqual("HTTP_302", moved.code)
        finally:
            server.shutdown()
            server.server_close()
        self.assertEqual([
            ("POST", "/OAuth/Begin", "key-1", "application/json", b'{"returnUrl": "https://mrpc.pro/my"}'),
            ("GET", "/OAuth/Result?state=a%20b", "key-1", None, b""),
            ("GET", "/OAuth/Result?state=elsewhere", "key-1", None, b"")], seen)
        async with CTraderAccount("key-1", f"http://127.0.0.1:{server.server_port}") as account:
            self.assertEqual("UNAVAILABLE", (await self.refused(account.begin_browser_sign_in())).code)


if __name__ == "__main__":
    unittest.main()
