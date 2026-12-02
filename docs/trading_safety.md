# Trading safely

The snippets on this page use:

```python
from decimal import Decimal
from MetaRpcCTrader import TradeOutcomeUnknown, CTraderService, CTraderSugar, ctrader_pb2 as pb

service: CTraderService      # CTraderService(account)
sugar: CTraderSugar          # CTraderSugar(service)
```

The five trading calls are `order_send`, `order_cancel`, `order_modify`, `position_close` and `position_modify`.
**The SDK sends each of them exactly once.** Sending an order twice could open two positions.

## Send, wait, find the position, protect, close

```python
if await service.positions("EURUSD"):                         # an older position could be changed by the order
    raise SystemExit("close it first")
result = await sugar.buy_market_and_wait("EURUSD", 1000)      # sends once, then only reads
if result.command.state in (pb.REJECTED, pb.EXPIRED_BEFORE_DISPATCH):
    print("refused:", result.command.error_code)
elif result.position is None:
    print("WARNING: the broker named no position, but one may be open. Check your account.")
    print("new or different now:", [p.id for p in result.candidates])   # may belong to another trade
elif not result.is_new or result.filled is None:
    print("WARNING: the order changed an older position. Do not close or protect all of it.")
else:
    print("filled", result.filled)                            # may be less than 1000
    position_id = result.position.id
    await service.wait_for_result(await sugar.protect(position_id, stop_loss=Decimal("1.05")))
    await service.wait_for_result(await sugar.close(position_id, result.filled))
    still_open = any(p.id == position_id for p in await service.positions())
```

`examples/trading.py` does this with every error handled: if a step fails it still tries once to close, and it prints a warning whenever the position may be open.

## Accounts that net positions

Some accounts have one position per symbol. An order then adds to it, reduces it or turns it around. The result says so:

| Field | Meaning |
| :-- | :-- |
| `position` | the position the broker named for this order, never a guess. None when it named none |
| `candidates` | without a name: positions that are new or different now. They may belong to another trade, so do not close them |
| `is_new` | True: the order opened the position. False: it existed before |
| `older_changed` | an older position of the symbol is gone or smaller. Nobody can tell what this order did |
| `filled` | units this order added. None when nobody can tell: the order went against an older position, or somebody else traded at the same time |

`close(position_id)` closes all of a position, also the units that were there before. `close(position_id, None)` is refused, so an unknown `filled` never closes everything. Close `result.filled` units instead, and do not change the stop of an older position.

## Stopping your program

When the task is cancelled while a trade is on its way, you get `TradeOutcomeUnknown` with `stopped` True. Raise it again, so that your program really stops:

```python
while True:
    try:
        await sugar.buy_market("EURUSD", 1000)
    except TradeOutcomeUnknown as lost:
        if lost.stopped:
            raise
        ...
```

If it is swallowed all the same, `order_send` refuses to open anything more in that task: it raises `CancelledError`. Closing is still possible.

## Command states

| State | Meaning | What to do |
| :-- | :-- | :-- |
| `ACCEPTED`, `DISPATCHING` | the service has it and is sending it to the broker | wait |
| `SUBMITTED` | sent to the broker, result not known yet. A limit or stop order stays here while it waits in the market | wait, or watch the order |
| `COMPLETED` | processing finished. **It does not mean "fully filled"**: an order can be filled in part or cancelled | read the position and its size |
| `REJECTED` | refused, see `error_code`. This is an answer, not an exception | nothing was done |
| `EXPIRED_BEFORE_DISPATCH` | never sent to the broker | nothing was done |
| `EXECUTION_UNKNOWN` | nobody knows; neither success nor failure | wait, then check positions and orders |

`wait_for_result` waits up to 45 seconds and only reads. Afterwards it returns the last known command, which may still not be final.
On cTrader only `OrderSend` can be settled this way. For the other four calls read the positions and orders and decide from them.

## When the answer is lost

The network can fail after the order was sent. Then nobody knows yet whether it was executed. The SDK raises `TradeOutcomeUnknown`:

```python
try:
    command = await sugar.buy_market("EURUSD", 1000)
except TradeOutcomeUnknown as lost:
    command = await service.resolve_outcome(lost)  # only reads, never sends the order again
    if command is None:
        ...  # no record. This alone proves nothing: check the open positions
```

`lost.operation`, `lost.client_request_id` and `lost.connection_id` name the trade. They survive `pickle`, so a process pool does not lose them. `resolve_outcome` asks that connection, also after you connected again.
If the service cannot be reached in time, it raises the same `TradeOutcomeUnknown` again.
With a trial, ask while the old connection is still open.

You get this error unless the server itself surely refused the request. Stream resets, proxy error pages, time limits and unreadable answers all count as unknown.
You also get it when you cancel the task, or when `asyncio.wait_for` times out, while the order is on its way.
So a cancelled task ends with `TradeOutcomeUnknown` instead of `CancelledError`.

## Request ids

Every trade carries a `client_request_id` of 8 to 100 characters (`A-Z a-z 0-9 _ -`). The SDK makes one when you give none.
Every exception of a trading call has it. A request id protects against a second trade only on the same connection.
If you use one request id on several connections, `wait_for` needs `connection_id`; without it you get `AMBIGUOUS_REQUEST_ID`.
