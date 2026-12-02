# Getting started

The snippets on this page use:

```python
from MetaRpcCTrader import CTraderAccount, to_decimal

access_token: str       # yours, from a safe place
account: CTraderAccount
```

## Install

Python 3.11 or newer. Install from the repository:

```bash
pip install "git+https://github.com/MetaRPC/PyCTrader.git#subdirectory=package"
```

## API key

Get a key at [mrpc.pro/my](https://mrpc.pro/my). Pass it as `api_key`, or set the environment variable `MRPC_API_KEY`.

## Trial

Without a key the SDK sends `TRIAL`, and `account.is_trial` is True.

* A trial lasts about 15 minutes and allows 3 connections per sign-in.
* The service chooses the connection ids. An id of your own is ignored.
* Treat the connection id and the sign-in address as secrets.
* Never trade unattended with a trial: the connection ends while your positions stay open.

## Sign in

In the browser:

```python
async with CTraderAccount() as account:
    sign_in = await account.begin_browser_sign_in()
    print(sign_in.authorize_url)          # open this in your own browser
    accounts = await account.complete_browser_sign_in(sign_in)
```

Open the address in the browser of the person who owns the account. Never send it to somebody else.
The wait lasts 10 minutes by default and survives short network errors. After an error you may call `complete_browser_sign_in` again with the same `sign_in`.

Or with a Spotware Open API access token you already have:

```python
await account.authenticate_with_tokens(access_token)
```

!!! warning "A refresh token is used up"
    If you also pass a refresh token, the service exchanges it at once and your copies of both tokens stop working.
    Pass only the access token when you keep your own refresh token. Or keep `account.grant_id` (a secret) and connect with it next time, without a new sign-in:
    `await account.connect(account_id, grant_id)`.

## Choose an account and connect

`account.accounts` lists the accounts of this sign-in: number, name, currency, live or demo. Show them and let the user choose one. The list may be empty.

```python
chosen = next(a for a in account.accounts if not a.live)  # the one your user chose
try:
    await account.connect(chosen.account_id)
    summary = await account.account_summary()
    print(to_decimal(summary.balance), summary.currency)
finally:
    failed = await account.disconnect_all()
    if failed:
        print("WARNING: a connection may still be open and billed. Check https://mrpc.pro/my")
```

`disconnect_all` tries every connection, goes on after an error and returns the ids it could not close. A connection the service does not know counts as closed.
It finishes within about 10 seconds, also when the task is cancelled meanwhile. It waits for a `connect` that is still on its way (a stopped `connect` goes on
in the background, so that it can be closed), and after a `connect` without an answer it needs 5 seconds more before it believes "not found". `disconnect` does the same for one connection.

!!! warning "Ctrl+C, SIGTERM and killing the process"
    `asyncio.run` turns Ctrl+C into a cancel, so `finally` blocks run. By default SIGTERM ends Python without them, and killing the process always does.
    On Windows, closing the console window ends Python at once, and no program can clean up after that. Use Ctrl+C.
    `examples/sign_in.py` shows how to handle SIGTERM and SIGHUP (a closed terminal) too. A second Ctrl+C does not stop a disconnect that is running; more of them may.
    After a broken pipe (`| head`) `print` raises an error: print in a way that cannot stop your clean-up.

!!! danger "Billing"
    A connection is billed from `connect` until `disconnect`. The first hour is the minimum.
    `close()`, leaving `async with` and ending the program do not stop it. A forgotten connection costs money until your balance is used up.

`connect` fills `account.id`, the connection id. Keep it private. Upper case, lower case and a form without dashes are the same id.

* Every call uses the connection that was current when you made the call. A later `connect` never moves a running call, stream or helper to another account.
* Connecting again does not close the earlier connection. `account.connection_ids` lists all that are open, or may be open.
* When the answer of `connect` is lost, the id it tried stays in `connection_ids` (and in the exception). Call `connect` again with the same account: it sends the same id, so there is no second connection. (A trial ignores this.)
* Pass your own GUID as `id` to the constructor to use the same connection id on every run. From the first call or stream that is sent with it, it is in `connection_ids`, and `disconnect_all` closes it, also after a restart. `connect_by_token` checks whether it is open. One id belongs to one account at a time. After `disconnect` it may be opened for another account; calls and streams that were started before then end with `CONNECTION_REPLACED`, and the symbol list is read again.
* Use one account object in one event loop. In a second `asyncio.run` it opens a new channel by itself; in a loop of another thread that runs at the same time you get `WRONG_EVENT_LOOP` and nothing is sent.

`disconnect` closes the connection. Open positions and orders stay at the broker.
