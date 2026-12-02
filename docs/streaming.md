# Streaming

The snippets on this page use:

```python
from MetaRpcCTrader import CTraderAccount, to_decimal, ctrader_pb2 as pb

account: CTraderAccount      # connected, see "Getting started"
symbol: pb.Instrument          # await service.symbol("EURUSD")
```

```python
def told(stream, reason):
    print(stream, "subscribes again:", reason.code)

async with account.on_quotes([symbol.id], on_reconnect=told) as stream:
    async for event in stream:
        print(to_decimal(event.quote.bid), to_decimal(event.quote.ask))
```

`async with` closes the stream at once when you leave the loop.

* `on_quotes(symbol_ids)`: prices of 1 to 20 symbols
* `on_trade()`: the full list of positions and orders. It comes on every change and repeats while nothing changes, about once a second. Compare it with the previous list to find changes.
* `on_account()`: account figures, at least once a second

## Slow loops

A reader runs in the background. If your loop is slower than the stream, you get the newest price of every symbol (`on_quotes`) or the newest list (`on_trade`, `on_account`);
older events are left out. Look at `timestamp_ms` of the event, and at gaps in `sequence`.

## One connection

A stream stays on the connection that was current when you opened it. If that connection is gone, the stream ends with `TERMINAL_INSTANCE_NOT_FOUND`.

## It subscribes again by itself

| Reason | `reason.code` |
| :-- | :-- |
| the service ended the stream normally, as it does on every update | `STREAM_ENDED` |
| nothing arrived for 45 seconds (`stream_silence_timeout`) | `STREAM_SILENT` |
| short outage, broken link, stream reset | `UNAVAILABLE`, `INTERNAL`, `UNKNOWN`, `CANCELLED` |
| too many requests | `RATE_LIMITED`, `AUTHORITY_BUSY`, `RESOURCE_EXHAUSTED` |
| the service asks for a fresh start | `ACCOUNT_RESYNCHRONIZATION_REQUIRED`, `TRADE_HISTORY_OVERFLOW_RESYNCHRONIZE` |

It waits 0.5 seconds at first and 10 seconds at most. Event sequence numbers then start again. Any other error ends the stream with `ApiException`.

`on_reconnect(stream, reason)` runs on the thread of the event loop. Keep it short. An error it raises is logged and does not stop the stream.

A dead network link is noticed by a ping every 20 seconds.

## Stopping

Call `stream.stop()` from any task, thread or signal handler: the loop ends quietly. Leaving the loop or cancelling the reading task stops the stream too.
Stop your streams before you call `account.close()`.
