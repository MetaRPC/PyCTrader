"""Tests against an in-process fake service. Run: python -m unittest discover -s tests -v"""
import asyncio
import contextlib
import gc
import io
import os
import sys
import unittest
from decimal import Decimal
from unittest import mock
import http.server
import threading

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import grpc  # noqa: E402

import fake  # noqa: E402
import raw_http2 as raw  # noqa: E402
from MetaRpcCTrader import (  # noqa: E402
    CTraderSignIn,
    ApiException, TradeOutcomeUnknown, CTraderAccount, CTraderService, CTraderSugar, dec, to_decimal, ctrader_pb2 as pb)
from MetaRpcCTrader.helpers import ctrader_account as account_module  # noqa: E402
from MetaRpcCTrader.helpers.errors import reason_of  # noqa: E402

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
        with self.assertRaises(RuntimeError):
            await self.account.symbols()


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
        await asyncio.wait_for(self.state.started.wait(), 5)
        task.cancel()
        e = await self.refused(task, TradeOutcomeUnknown)
        self.assertEqual(self.state.requests["OrderSend"].client_request_id, e.client_request_id)
        self.assertEqual((grpc.StatusCode.CANCELLED, 1), (e.status_code, self.state.count("OrderSend")))

    async def test_wait_for_around_a_trade_keeps_its_request_id(self):
        self.state.trade_delay = 5
        e = await self.refused(asyncio.wait_for(trades(self.account)["OrderModify"](), 0.5), TradeOutcomeUnknown)
        self.assertEqual(self.state.requests["OrderModify"].client_request_id, e.client_request_id)
        self.assertEqual(1, self.state.count("OrderModify"))

    async def test_a_trade_is_not_sent_again_when_the_server_goes_away(self):
        self.state.trade_delay = 5
        task = asyncio.ensure_future(trades(self.account)["PositionClose"]())
        await asyncio.wait_for(self.state.started.wait(), 5)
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
        await asyncio.wait_for(self.state.started.wait(), 5)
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
        command = await self.service.resolve_outcome(e, 0.3, poll_interval=0.05)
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
        self.assertIs(done, await self.service.wait_for_result(done))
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
        self.assertEqual("o9", (await asyncio.wait_for(self.service.wait_for_result(command), 2)).order_id)
        self.assertEqual(0, self.state.count("GetCommand"))
        self.assertEqual("o9", (await asyncio.wait_for(self.service.wait_for("OrderSend", command.client_request_id), 2)).order_id)

    async def test_buy_market_and_wait_finds_the_position_of_a_submitted_order(self):
        self.state.command_states, self.state.command_position = [pb.DISPATCHING, pb.SUBMITTED], "p9"
        result = await self.sugar.buy_market_and_wait("EURUSD", 1000)
        self.assertEqual((pb.COMPLETED, "p9", Decimal(1000)), (result.command.state, result.position.id, result.filled))
        self.assertEqual(1, self.state.count("OrderSend"))

    async def test_buy_market_and_wait_compares_the_positions_when_there_is_no_position_id(self):
        part = pb.DecimalValue(value="400")
        self.state.opened = [pb.Position(id="n1", symbol_id="7", side="buy", quantity=part), pb.Position(id="n2", symbol_id="8", side="buy", quantity=part),
                             pb.Position(id="n3", symbol_id="7", side="sell", quantity=part)]
        result = await self.service.market_order_and_wait("EURUSD", "buy", 1000, poll_interval=0.01)
        self.assertEqual(("n1", Decimal(400)), (result.position.id, result.filled))  # partly filled, and it says so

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
        self.assertEqual(("p1", Decimal(250)), (result.position.id, result.filled))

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
            await asyncio.wait_for(asyncio.wait_for(self.sugar.buy_market_and_wait("EURUSD", 1000), 0.3), 2)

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
                await asyncio.wait_for(self.first(self.account.on_quotes(["7"], on_reconnect=lambda name, reason: told.append((name, reason.status_code)))), 5)
                self.assertEqual([("OnQuotes", failure[0])], told)

    async def test_a_stream_ends_on_every_other_reason(self):
        code = grpc.StatusCode
        for failure in ((code.NOT_FOUND, "TERMINAL_INSTANCE_NOT_FOUND: gone"), (code.FAILED_PRECONDITION, "REAUTHENTICATION_REQUIRED"), (code.PERMISSION_DENIED, ""),
                        (code.INTERNAL, "SOME_REASON: text"), (code.UNKNOWN, "SOME_REASON"), (code.INVALID_ARGUMENT, "bad"), (code.UNAUTHENTICATED, "API_KEY_INVALID: no")):
            with self.subTest(failure=failure):
                self.state.stream_failures = [failure] * 2
                self.assertEqual(failure[0], (await self.refused(asyncio.wait_for(self.first(self.account.on_quotes(["7"])), 5))).status_code)
                self.assertEqual(1, len(self.state.stream_failures))

    async def test_a_failing_callback_does_not_stop_the_stream(self):
        def broken(name, reason):
            raise RuntimeError("a mistake of the caller")
        with self.assertLogs("MetaRpcCTrader", "ERROR"):
            self.assertEqual(2, len(await asyncio.wait_for(self.first(self.account.on_quotes(["7"], on_reconnect=broken), 2), 5)))

    async def test_a_silent_stream_is_dropped_and_opened_again(self):
        self.account.stream_silence_timeout, self.state.silent_streams = 0.3, 1
        told = []
        # the first subscription sends one event and is then silent, so is the second ("quiet")
        await asyncio.wait_for(self.first(self.account.on_quotes(["quiet"], on_reconnect=lambda name, reason: told.append(reason.code)), 2), 10)
        self.assertEqual((2, ["STREAM_SILENT"]), (self.state.count("OnQuotes"), told))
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
                    with self.assertRaises(asyncio.TimeoutError):
                        while True:
                            await asyncio.wait_for(events.__anext__(), 4)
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
        self.assertEqual("CANCELLED", (await self.refused(asyncio.wait_for(task, 5))).code)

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
        self.assertEqual("INSUFFICIENT_FUNDS", (await self.refused(asyncio.wait_for(read(), 5))).code)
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
            "Disconnect": self.account.disconnect(), "GetCommand": self.account.get_command("OrderSend", "request-1")}
        stream = self.account.on_quotes(["7"])
        await self.account.connect("43")
        for name, call in prepared.items():
            await call
            self.assertEqual(first, self.state.metadata[name]["id"], name)
        await StreamTests.first(self, stream)
        self.assertEqual(first, self.state.metadata["OnQuotes"]["id"])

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


class ValueTests(unittest.TestCase):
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
        self.assertIn("WARNING: no position was found", await self.run_example("trading"))

    async def test_the_examples_disconnect_also_after_an_error(self):
        sign_in = __import__("sign_in")

        async def broken(account):
            raise RuntimeError("example failed")
        env = {"CTRADER_ACCESS_TOKEN": "access", "CTRADER_ACCOUNT_NUMBER": "1001"}
        with mock.patch.dict(os.environ, env), contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaises(RuntimeError):
                await sign_in.session(broken, self.account)
            self.assertEqual((1, ()), (self.state.count("Disconnect"), self.account.connection_ids))
            self.assertEqual("", self.state.requests["Authenticate"].refresh_token)
            self.state.connect_failure = grpc.StatusCode.UNAVAILABLE, ""
            with self.assertRaises(ApiException):
                await sign_in.session(broken, self.account)
            self.assertEqual((2, ()), (self.state.count("Disconnect"), self.account.connection_ids))
            for accounts in ([], [pb.ProviderAccount(account_number="1001", live=True)], [pb.ProviderAccount(account_number="7")]):
                with self.assertRaises(SystemExit):
                    await sign_in.choose(accounts)

    async def test_trading_does_not_send_a_lost_order_again(self):
        self.state.trade_failure = grpc.StatusCode.UNAVAILABLE
        self.state.command_failures = [(grpc.StatusCode.NOT_FOUND, "Command not found.")] * 99
        self.assertIn("outcome: no record", await self.run_example("trading"))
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

    async def test_a_server_that_never_answers_does_not_stretch_the_wait(self):
        async with Proxy("http://127.0.0.1:%s" % self.address.split(":")[-1]) as proxy:
            proxy.frozen = True
            async with CTraderAccount("key-1", proxy.address) as account:
                started = asyncio.get_running_loop().time()
                self.assertEqual("UNAVAILABLE", (await self.refused(account.complete_browser_sign_in(CTraderSignIn("", "s"), 1.5, poll_interval=0.2))).code)
                self.assertLess(asyncio.get_running_loop().time() - started, 4)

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
