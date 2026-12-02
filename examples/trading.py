"""Opens the smallest EURUSD position on a DEMO account, gives it a stop loss and closes it. Run: python examples/trading.py"""
from decimal import Decimal

from MetaRpcCTrader import TradeOutcomeUnknown, CTraderService, CTraderSugar, to_decimal, ctrader_pb2 as pb


def name(command):
    return pb.CommandState.Name(command.state)


async def run(account):
    service = CTraderService(account)
    sugar = CTraderSugar(service)
    symbol = await service.symbol("EURUSD")
    units = to_decimal(symbol.min_quantity) or 1000
    try:
        # Sends the order once, waits for its result and finds the position.
        result = await sugar.buy_market_and_wait("EURUSD", units)
        print(f"buy: {name(result.command)} {result.command.error_code}")
        if result.command.state in (pb.REJECTED, pb.EXPIRED_BEFORE_DISPATCH):
            return  # refused, nothing was opened
        if result.position is None:
            print("WARNING: no position was found, but one may be open. Check your account.")
            return
        position = result.position
        print(f"position {position.id}: {to_decimal(position.quantity)} units, {result.filled} of them from this order (wanted {units})")

        price = to_decimal(position.price)
        if price is not None:
            stop = (price * Decimal("0.99")).quantize(Decimal(1).scaleb(-symbol.digits))
            print(f"stop loss at {stop}: {name(await service.wait_for_result(await sugar.protect(position.id, stop_loss=stop)))}")

        closed = await service.wait_for_result(await sugar.close(position.id))
        print(f"close: {name(closed)} {closed.error_code}")
        # COMPLETED means "processing finished". Only the list of positions shows that it is really gone.
        if any(p.id == position.id for p in await service.positions()):
            print("WARNING: the position is still open. Check your account.")
        else:
            print("the position is closed")
    except TradeOutcomeUnknown as lost:
        # The answer was lost. Ask what happened. Never send the order again blindly.
        print(f"lost answer of {lost.operation}, request id {lost.client_request_id}")
        found = await service.resolve_outcome(lost)
        print("outcome: " + (name(found) if found else "no record"))
        print("WARNING: a position may be open. Check your account.")


if __name__ == "__main__":
    from sign_in import main
    main(run)
