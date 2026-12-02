"""Shared by the examples: signs in, lets you choose a DEMO account, connects it, runs one example and always disconnects.

An open connection is billed until it is disconnected. Ending the program does not stop it.

Ctrl+C stops the example in order: no new order is sent, the trading example tries once to close what it opened, and the connection is closed.
Pressing Ctrl+C again does not interrupt that.
SIGTERM, SIGHUP (Linux and macOS: the terminal was closed) and Ctrl+Break: the warnings are printed first, then everything is closed within about 4 seconds,
because such a stop is often followed by a kill.
Windows: closing the console window ends Python at once. Nothing is closed or printed then. Use Ctrl+C.

Settings come from environment variables:
  MRPC_API_KEY              your key from https://mrpc.pro/my (without it the key TRIAL is used: about 15 minutes)
  CTRADER_ACCESS_TOKEN      your Spotware access token; without it your browser is used.
                            No refresh token is sent: the service would use it up.
  CTRADER_ACCOUNT_NUMBER    the demo account to use; without it you are asked
"""
import asyncio
import os
import signal
import sys
import threading

HARD_LIMIT = 4.0   # seconds for everything after a hard stop
hard_stop = []     # not empty after a hard stop
at_risk = []       # functions that say what may be open, for the warnings of a hard stop

from MetaRpcCTrader import ApiException, CTraderAccount


def say(text, file=None):
    """print() that never fails: the output may be a pipe or a terminal that is gone, and the clean-up must go on."""
    for out in (file or sys.stdout, sys.stderr):
        try:
            print(text, file=out, flush=True)
            return
        except (OSError, ValueError):
            pass


async def sign_in(account):
    access = os.environ.get("CTRADER_ACCESS_TOKEN", "")
    if access:
        await account.authenticate_with_tokens(access)
        return
    started = await account.begin_browser_sign_in()
    print("Open this address in your own browser and allow access:")
    print(started.authorize_url)
    await account.complete_browser_sign_in(started)


async def ask(prompt):
    """input() in a thread that does not keep the program alive, so that Ctrl+C works while it waits."""
    loop, answer = asyncio.get_running_loop(), asyncio.get_running_loop().create_future()

    def read():
        try:
            text = input(prompt)
        except (EOFError, KeyboardInterrupt):
            text = ""
        loop.call_soon_threadsafe(lambda: answer.done() or answer.set_result(text))
    threading.Thread(target=read, daemon=True).start()
    return (await answer).strip()


async def choose(accounts):
    """Shows the accounts and returns the demo account you choose. Live accounts are refused."""
    if not accounts:
        raise SystemExit("This sign-in has no accounts.")
    for a in accounts:
        print(f"account {a.account_number}  {a.name}  {a.currency}  {'live' if a.live else 'demo'}")
    wanted = os.environ.get("CTRADER_ACCOUNT_NUMBER") or await ask("Account number to use: ")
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
        # Also after an error, after Ctrl+C, and when the answer of connect was lost.
        failed = await close_connections(account)
        if failed:
            say(f"WARNING: {len(failed)} connection(s) may still be open and billed. Check https://mrpc.pro/my", sys.stderr)


async def close_connections(account):
    """disconnect_all, with a short limit after a hard stop. Returns the ids that may still be open."""
    if not hard_stop:
        return await account.disconnect_all()
    if not account.connection_ids:
        return []
    closing = asyncio.ensure_future(account.disconnect_all())
    await asyncio.wait((closing,), timeout=HARD_LIMIT / 2)
    closing.add_done_callback(lambda j: j.cancelled() or j.exception())  # seen: no "never retrieved" message
    return closing.result() if closing.done() else list(account.connection_ids)


async def _main(run):
    task, loop = asyncio.current_task(), asyncio.get_running_loop()
    asked = []
    hard_stop.clear()
    at_risk.clear()

    def stop(number):
        if not asked:
            asked.append(True)
            if number != signal.SIGINT:
                hard_stop.append(True)
                for text in [f() for f in reversed(at_risk)]:  # first of all: there may be no time for anything else
                    if text:
                        say("WARNING: " + text, sys.stderr)
            task.cancel()
            say("Stopping. Please wait.", sys.stderr)
        else:
            say("Already stopping. Please wait.", sys.stderr)

    before = {}
    for name in ("SIGINT", "SIGTERM", "SIGHUP", "SIGBREAK"):
        if hasattr(signal, name):
            number = getattr(signal, name)
            before[number] = signal.signal(number, lambda n, _: loop.call_soon_threadsafe(stop, n))
    try:
        async with CTraderAccount() as account:
            at_risk.append(lambda: "the connection may still be open and billed. Check https://mrpc.pro/my" if account.connection_ids else "")
            await session(run, account)
    finally:
        for number, handler in before.items():
            signal.signal(number, handler)


def main(run):
    try:
        asyncio.run(_main(run))
    except ApiException as error:
        say(f"{error.code}: {error.message}", sys.stderr)
        raise SystemExit(1) from None
    except asyncio.CancelledError:
        raise SystemExit("Stopped.") from None
