"""Reads the account and one price. Sends no orders. Run: python examples/quickstart.py"""
from MetaRpcCTrader import CTraderService, to_decimal


async def run(account):
    summary = await account.account_summary()
    equity = to_decimal(summary.equity)
    print(f"balance {to_decimal(summary.balance)} {summary.currency}, equity {'not available' if equity is None else equity}")
    quote = await CTraderService(account).quote("EURUSD")
    print(f"EURUSD {quote.bid} / {quote.ask}")


if __name__ == "__main__":
    from sign_in import main
    main(run)
