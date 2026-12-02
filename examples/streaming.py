"""Prints live EURUSD prices for 30 seconds. Sends no orders. Run: python examples/streaming.py"""
import asyncio
from contextlib import aclosing

from MetaRpcCTrader import CTraderService, to_decimal


async def run(account, seconds=30):
    symbol = await CTraderService(account).symbol("EURUSD")

    async def read():
        stream = account.on_quotes([symbol.id], on_reconnect=lambda name, reason: print(f"{name} subscribes again: {reason.code}"))
        async with aclosing(stream) as events:  # closes the stream at once when the loop ends
            async for event in events:
                if event.HasField("quote"):
                    print(f"{to_decimal(event.quote.bid)} / {to_decimal(event.quote.ask)}")

    try:
        await asyncio.wait_for(read(), seconds)
    except asyncio.TimeoutError:
        pass
    print("stream ended")


if __name__ == "__main__":
    from sign_in import main
    main(run)
