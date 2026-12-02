"""Shared by the examples: signs in, lets you choose a DEMO account, connects it, runs one example and always disconnects.

An open connection is billed until it is disconnected. Ending the program does not stop it.

Settings come from environment variables:
  MRPC_API_KEY              your key from https://mrpc.pro/my (without it the key TRIAL is used: about 15 minutes)
  CTRADER_ACCESS_TOKEN      your Spotware access token; without it your browser is used.
                            No refresh token is sent: the service would use it up.
  CTRADER_ACCOUNT_NUMBER    the demo account to use; without it you are asked
"""
import asyncio
import os
import sys

from MetaRpcCTrader import ApiException, CTraderAccount


async def sign_in(account):
    access = os.environ.get("CTRADER_ACCESS_TOKEN", "")
    if access:
        await account.authenticate_with_tokens(access)
        return
    started = await account.begin_browser_sign_in()
    print("Open this address in your own browser and allow access:")
    print(started.authorize_url)
    await account.complete_browser_sign_in(started)


async def choose(accounts):
    """Shows the accounts and returns the demo account you choose. Live accounts are refused."""
    if not accounts:
        raise SystemExit("This sign-in has no accounts.")
    for a in accounts:
        print(f"account {a.account_number}  {a.name}  {a.currency}  {'live' if a.live else 'demo'}")
    wanted = os.environ.get("CTRADER_ACCOUNT_NUMBER") or (await asyncio.to_thread(input, "Account number to use: ")).strip()
    for a in accounts:
        if a.account_number == wanted:
            if a.live:
                raise SystemExit("That is a live account. These examples use demo accounts only.")
            return a
    raise SystemExit("That is not one of the accounts above.")


async def session(run, account):
    await sign_in(account)
    chosen = await choose(account.accounts)
    try:
        await account.connect(chosen.account_id)
        await run(account)
    finally:
        # Also after an error, and also when the answer of connect was lost.
        for connection_id in account.connection_ids:
            try:
                await account.disconnect(connection_id=connection_id)
            except ApiException as error:
                print(f"Not disconnected ({error.code}). Check your open connections at https://mrpc.pro/my", file=sys.stderr)


async def _main(run):
    async with CTraderAccount() as account:
        await session(run, account)


def main(run):
    try:
        asyncio.run(_main(run))
    except ApiException as error:
        print(f"{error.code}: {error.message}", file=sys.stderr)
        raise SystemExit(1) from None
