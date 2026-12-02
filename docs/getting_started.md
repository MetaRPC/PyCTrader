# Getting started

## Install

Python 3.10 or newer. Install from the repository:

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
try:
    await account.connect(chosen.account_id)
    summary = await account.account_summary()
    print(to_decimal(summary.balance), summary.currency)
finally:
    for connection_id in account.connection_ids:
        await account.disconnect(connection_id=connection_id)
```

!!! danger "Billing"
    A connection is billed from `connect` until `disconnect`. The first hour is the minimum.
    `close()`, leaving `async with` and ending the program do not stop it. A forgotten connection costs money until your balance is used up.

`connect` fills `account.id`, the connection id. Keep it private.

* Every call uses the connection that was current when you made the call. A later `connect` never moves a running call, stream or helper to another account.
* Connecting again does not close the earlier connection. `account.connection_ids` lists all that are open, or may be open.
* When the answer of `connect` is lost, call it again with the same account. It sends the same id, so there is no second connection. (A trial ignores this.)
* Pass your own GUID as `id` to the constructor to use the same connection id on every run. One id belongs to one account.

`disconnect` closes the connection. Open positions and orders stay at the broker.
