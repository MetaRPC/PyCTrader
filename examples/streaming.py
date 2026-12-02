"""Prints live EURUSD prices for 30 seconds. Sends no orders. Run: python examples/streaming.py"""
import asyncio

from MetaRpcCTrader import CTraderService, to_decimal


async def run(account, seconds=30):
    symbol = await CTraderService(account).symbol("EURUSD")

    def told(name, reason):
        print(f"{name} subscribes again: {reason.code}")

    async with account.on_quotes([symbol.id], on_reconnect=told) as stream:
        asyncio.get_running_loop().call_later(seconds, stream.stop)  # stop() works from anywhere; the loop below then ends quietly
        async for event in stream:
            if event.HasField("quote"):
                print(f"{to_decimal(event.quote.bid)} / {to_decimal(event.quote.ask)}")
    print("stream ended")


if __name__ == "__main__":
    from sign_in import main
    main(run)
