"""Raw requests and replies, without the service layer. Sends no orders. Run: python examples/low_level.py"""
import time

from MetaRpcCTrader import ctrader_pb2 as pb

DAY_MS = 24 * 60 * 60 * 1000


async def run(account):
    capabilities = await account.get_capabilities()
    print(f"{capabilities.provider}: order types {', '.join(capabilities.order_types)}")
    now = int(time.time() * 1000)
    symbols = (await account.symbols()).instruments
    print(f"{len(symbols)} instruments")
    if symbols:
        bars = await account.bars(pb.BarsRequest(symbol_id=symbols[0].id, period="H1", from_ms=now - DAY_MS, to_ms=now, limit=100))
        print(f"{len(bars.bars)} bars of {symbols[0].name}")
    deals = await account.history(pb.HistoryRequest(from_ms=now - 7 * DAY_MS, to_ms=now, limit=1000))
    # coverage says how far back the list really goes; has_more means that the limit cut it
    print(f"{len(deals.deals)} deals, coverage {deals.coverage}, more {deals.has_more}")
    operations = await account.balance_operations(pb.HistoryRequest(from_ms=now - 7 * DAY_MS, to_ms=now))
    print(f"{len(operations.operations)} balance operations in the last 7 days")
    for entry in (await account.journal()).entries:
        print(f"{entry.timestamp_ms} {entry.kind} {entry.message}")


if __name__ == "__main__":
    from sign_in import main
    main(run)
