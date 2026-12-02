# CTraderService

The snippets on this page use:

```python
from MetaRpcCTrader import CTraderAccount, CTraderService

account: CTraderAccount      # connected, see "Getting started"
```

The middle layer: `Decimal` values and symbol names.

```python
service = CTraderService(account)
print(await service.balance(), await service.equity())
bid, ask = await service.quote("EURUSD")
positions = await service.positions("EURUSD")
```

| Method | What it does |
| :-- | :-- |
| `balance()`, `equity()` | `Decimal`, or `None` when not available |
| `symbol(name_or_id)` | finds an instrument; see below |
| `quote(symbol)` | bid and ask |
| `positions(symbol)` | open positions, all or of one symbol |
| `history(from_ms, to_ms, limit)`, `bars(symbol, period, from_ms, to_ms, limit)` | `limit` is 1 to 1000, 1000 by default |
| `order(symbol, side, type, quantity, price, stop_loss, take_profit, client_request_id)` | places an order, sent exactly once |
| `wait_for_result(command, timeout)` | waits for the final state of a command |
| `wait_for(operation, client_request_id, timeout)` | the same, when you have only the request id |
| `resolve_outcome(lost, timeout)` | finds out what became of a trade whose answer was lost |
| `market_order_and_wait(symbol, side, quantity, timeout)` | sends once, waits, finds the position and its real size |

`side` is `buy` or `sell`. `type` is `market`, `limit` or `stop`. `quantity` is in units.

## Symbols

Symbol ids belong to one connection: the same id can be another instrument on another account. The service reads the list again after every connect.
An exact name wins, then a name that differs only in upper and lower case, then an id. If two instruments fit, you get `SYMBOL_AMBIGUOUS` and nothing is sent.
