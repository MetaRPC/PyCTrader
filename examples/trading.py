"""Opens the smallest EURUSD position on a DEMO account, gives it a stop loss and closes it. Run: python examples/trading.py

It needs an account without an open EURUSD position: on an account that nets positions the order would change that one.
"""
import asyncio
from decimal import Decimal

import sign_in
from sign_in import main, say
from MetaRpcCTrader import ApiException, TradeOutcomeUnknown, CTraderService, CTraderSugar, to_decimal, ctrader_pb2 as pb

SYMBOL = "EURUSD"


def name(command):
    return pb.CommandState.Name(command.state)


class Opened:
    """What this run may have open."""

    maybe = False          # an order was sent, and no one knows yet that nothing is open
    position_id = ""
    wanted = None          # what this run ordered
    units = None           # what this run bought
    lost = None            # a buy whose answer was lost
    close_sent = False     # a close is sent once, also when its outcome is unknown
    sending = False        # the buy is on its way

    def risk(self):
        if not (self.maybe or self.sending):
            return ""
        return (f"position {self.position_id}" if self.position_id else "a position") + " may still be open. Check your account."


async def run(account):
    service = CTraderService(account)
    sugar = CTraderSugar(service)
    symbol = await service.symbol(SYMBOL)
    if await service.positions(SYMBOL):
        say(f"There is an open {SYMBOL} position already. Close it first, or use another demo account. Nothing was sent.")
        return
    opened = Opened()
    sign_in.at_risk.append(opened.risk)
    try:
        await trade(service, sugar, symbol, opened)
    finally:
        if opened.maybe:  # an error, a refused step or Ctrl+C: try once to close
            await clean_up(service, sugar, opened)


async def trade(service, sugar, symbol, opened):
    units = opened.wanted = to_decimal(symbol.min_quantity) or 1000
    opened.sending = True
    try:
        # Sends the order once, waits for its result and finds the position.
        result = await sugar.buy_market_and_wait(SYMBOL, units)
    except TradeOutcomeUnknown as lost:
        opened.maybe, opened.lost = True, lost
        raise
    finally:
        opened.sending = False
    opened.maybe = result.command.state not in (pb.REJECTED, pb.EXPIRED_BEFORE_DISPATCH)  # before anything else can fail
    say(f"buy: {name(result.command)} {result.command.error_code}")
    if not opened.maybe:
        return  # refused, nothing was opened
    if result.older_changed:
        say("An older position changed. Nobody can tell what this order did.")
    if result.position is None:
        for p in result.candidates:
            say(f"The broker named no position. This one is new or different: {p.id}, {p.side} {to_decimal(p.quantity)}. It may belong to another trade.")
        return
    position = result.position
    opened.position_id, opened.units = position.id, result.filled
    say(f"position {position.id}: {to_decimal(position.quantity)} units, {result.filled} of them from this order (wanted {units})")
    if not result.is_new or result.filled is None:
        say("This order changed a position that was there before. Its stop loss is not touched.")
        return

    price = to_decimal(position.price)
    if price is not None:
        stop = (price * Decimal("0.99")).quantize(Decimal(1).scaleb(-symbol.digits))
        try:
            say(f"stop loss at {stop}: {name(await service.wait_for_result(await sugar.protect(position.id, stop_loss=stop)))}")
        except ApiException as error:
            if getattr(error, "stopped", False):
                raise  # Ctrl+C
            say(f"stop loss: {error.code}. Closing the position.")
    await close(service, sugar, opened)


async def close(service, sugar, opened):
    """Sends the close once and looks whether the position is really gone."""
    opened.close_sent = True
    try:
        closed = await service.wait_for_result(await sugar.close(opened.position_id, opened.units))
        say(f"close: {name(closed)} {closed.error_code}")
    except ApiException as error:
        if getattr(error, "stopped", False):
            raise  # Ctrl+C
        say(f"close: {error.code}")  # its outcome may be unknown: it is not sent again
    await look(service, opened)


async def look(service, opened):
    """COMPLETED means "processing finished". Only the list of positions shows that it is really gone."""
    for attempt in range(5):
        try:
            if not any(p.id == opened.position_id for p in await service.positions()):
                opened.maybe = False
                say("the position is closed")
                return
        except ApiException as error:
            say(f"reading the positions: {error.code}")
        await asyncio.sleep(1)


async def clean_up(service, sugar, opened):
    try:
        if sign_in.hard_stop:
            # Little time, and the warning was printed already. The close goes first; the connection is not kept waiting for its result for long:
            # a Disconnect that overtakes the close would make the service refuse it.
            closing = asyncio.ensure_future(try_to_close(service, sugar, opened))
            await asyncio.wait((closing,), timeout=sign_in.HARD_LIMIT / 2)
            disconnecting = asyncio.ensure_future(service.account.disconnect_all())
            await asyncio.wait((closing, disconnecting), timeout=sign_in.HARD_LIMIT / 2)
            for job in (closing, disconnecting):
                job.cancel()
                job.add_done_callback(lambda j: j.cancelled() or j.exception())  # seen: no "never retrieved" message
        else:
            await asyncio.wait_for(try_to_close(service, sugar, opened), 30)
    except (ApiException, ValueError, asyncio.TimeoutError) as error:
        say(f"clean-up: {getattr(error, 'code', type(error).__name__)}")
    finally:
        if opened.maybe:
            say("WARNING: " + opened.risk())


async def try_to_close(service, sugar, opened):
    if opened.lost is not None and not opened.position_id:
        # The answer was lost. Ask what happened. Never send the order again blindly.
        say(f"the answer of the buy was lost, request id {opened.lost.client_request_id}")
        found = await service.resolve_outcome(opened.lost, 15)
        say("outcome: " + (name(found) if found else "no record"))
        if found is not None and found.state in (pb.REJECTED, pb.EXPIRED_BEFORE_DISPATCH):
            opened.maybe = False
            return
        # Only the id the broker gave for this order counts. Any other position may belong to another trade.
        own = (found.position_id or found.confirmed_position.id) if found is not None else ""
        for p in await service.positions(SYMBOL):
            size = to_decimal(p.quantity)
            if own and p.id == own and p.side == "buy" and size is not None and size <= opened.wanted:
                opened.position_id, opened.units = p.id, size
    if opened.position_id and opened.units and not opened.close_sent:
        await close(service, sugar, opened)
    elif opened.position_id and opened.close_sent:
        await look(service, opened)


if __name__ == "__main__":
    main(run)
