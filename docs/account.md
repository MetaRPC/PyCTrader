# CTraderAccount

The low layer. One method per API call. Messages are in `ctrader_pb2`.
Every method takes an optional `connection_id`; without it the current connection is used.

| Method | What it does |
| :-- | :-- |
| `authenticate_with_tokens(access_token, refresh_token)` | signs in with Spotware tokens; a refresh token is used up |
| `begin_browser_sign_in()` | starts a browser sign-in |
| `complete_browser_sign_in(sign_in, timeout)` | waits for the person and returns the accounts |
| `authenticate(request)` | the raw sign-in call |
| `connect(account_id, grant_id)` | opens one account; billed until `disconnect` |
| `connect_by_token()` | checks the connection |
| `reconnect(force)` | repairs the broker link |
| `disconnect(connection_id)` | closes a connection and ends its billing |
| `disconnect_all()` | closes every connection; returns the ids that failed |
| `close()` | closes the network channel only; the connection stays open and billed |
| `connection_ids`, `is_trial` | connections not disconnected yet; whether the key is TRIAL |
| `get_capabilities()` | what the service supports; needs no connection |
| `account_summary()` | balance, equity, margin, profit |
| `opened_orders()` | open positions and pending orders |
| `history(request)` | deals, at most 31 days |
| `balance_operations(request)` | deposits, withdrawals and other balance operations, at most 31 days |
| `journal()` | recent events and commands |
| `symbols()` | all instruments; their ids belong to this connection |
| `symbol_info(symbol_id)` | one instrument |
| `quote(symbol_id)` | bid and ask |
| `required_margin(request)` | margin an order would need |
| `bars(request)` | price bars: M1 M5 M15 M30 H1 H4 D1 W1 MN1 |
| `get_command(operation, client_request_id)` | stored state of a trading command |
| `order_send(request)` | places an order |
| `order_cancel(request)` | cancels a pending order |
| `order_modify(request)` | changes a pending order |
| `position_close(request)` | closes a position or part of it; the quantity is required |
| `position_modify(request)` | changes stop loss or take profit |
| `on_quotes(symbol_ids)` | stream of prices of 1 to 20 symbols |
| `on_trade()` | stream of positions and orders |
| `on_account()` | stream of account figures |

Trading calls and `get_command` return a `TradeCommand`: it has every field of the `Command` message, and it knows its connection.

Time limits (`call_timeout`, `stream_silence_timeout`, the `timeout` of a wait) are seconds, more than 0 and at most 86400. Anything else is refused.

Reads are tried up to three times when the service is briefly unavailable (status `UNAVAILABLE`). Nothing else is repeated.

## Limits

* `history` and `bars` need a `limit` of 1 to 1000. The helpers of the service layer use 1000.
* The time range is at most 31 days. That is about 4 weekly bars or 1 monthly bar per call.
* `has_more` means that the limit cut the list: ask again with a later start.
* `coverage` of a history reply says how far back it really goes.

## Numbers

Money, prices and quantities are decimal text on the wire.

```python
from decimal import Decimal
from MetaRpcCTrader import ctrader_pb2, dec, to_decimal

request = ctrader_pb2.PlaceOrderRequest(price=dec(Decimal("1.10001")))  # a float is refused
balance = to_decimal(ctrader_pb2.AccountSummaryReply().balance)           # None means "not available", never zero
```

Quantities are units, not lots.
