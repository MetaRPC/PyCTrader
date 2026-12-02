# CTraderSugar

The snippets on this page use:

```python
from decimal import Decimal
from MetaRpcCTrader import CTraderAccount, CTraderSugar

account: CTraderAccount      # connected, see "Getting started"
```

The top layer: one line per trade. Quantities are units, not lots.

```python
sugar = CTraderSugar(account)
result = await sugar.buy_market_and_wait("EURUSD", 1000)
if result.position is None:
    print("No position found. One may be open: check your account.")
elif not result.is_new or result.filled is None:
    print("The order changed an older position. Check your account.")
else:
    await sugar.protect(result.position.id, stop_loss=Decimal("1.05"))
    await sugar.close(result.position.id, result.filled)
```

| Method | What it does |
| :-- | :-- |
| `buy_market_and_wait`, `sell_market_and_wait` | `(symbol, units)`: sends once, waits, returns command, position, filled units and whether the position is new |
| `buy_market`, `sell_market` | `(symbol, units)`: returns the first answer, often only `SUBMITTED` |
| `buy_limit`, `sell_limit`, `buy_stop`, `sell_stop` | `(symbol, units, price, stop_loss, take_profit)` |
| `protect(position_id, stop_loss, take_profit)` | a value left out is not changed |
| `clear_protection(position_id, stop_loss, take_profit)` | removes the stop loss and/or take profit |
| `close(position_id, units)` | closes part of a position; without `units` it reads the size and closes all of it |
| `close_all(symbol)` | closes positions one after another; returns one result per position |

`close_all` returns a list of `CloseResult`: position id, request id, whether it was sent, the command or the error.
A refused close does not stop the others. After an unknown outcome nothing more is sent, and the rest has `sent` False.
When you stop the task meanwhile and the result of any close is not known yet (also after an answer like `SUBMITTED`), `TradeOutcomeUnknown` is raised and its
`results` holds the list so far. A plain `CancelledError` means that every close that was sent has a final answer.

cTrader does not accept a stop loss or take profit on a market order. Open the position, then call `protect`.
