# Trading safely

The five trading calls are `order_send`, `order_cancel`, `order_modify`, `position_close` and `position_modify`.
**The SDK sends each of them exactly once.** Sending an order twice could open two positions.

## Send, wait, find the position, protect, close

```python
result = await sugar.buy_market_and_wait("EURUSD", 1000)      # sends once, then only reads
if result.command.state in (pb.REJECTED, pb.EXPIRED_BEFORE_DISPATCH):
    print("refused:", result.command.error_code)
elif result.position is None:
    print("WARNING: no position was found, but one may be open. Check your account.")
else:
    print("filled", result.filled)                            # may be less than 1000
    position_id = result.position.id
    await service.wait_for_result(await sugar.protect(position_id, stop_loss=Decimal("1.05")))
    await service.wait_for_result(await sugar.close(position_id))
    still_open = any(p.id == position_id for p in await service.positions())
```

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

`lost.operation`, `lost.client_request_id` and `lost.connection_id` name the trade. `resolve_outcome` asks that connection, also after you connected again.
If the service cannot be reached in time, it raises the same `TradeOutcomeUnknown` again.
With a trial, ask while the old connection is still open.

You get this error unless the server itself surely refused the request. Stream resets, proxy error pages, time limits and unreadable answers all count as unknown.
You also get it when you cancel the task, or when `asyncio.wait_for` times out, while the order is on its way.
So a cancelled task ends with `TradeOutcomeUnknown` instead of `CancelledError`.

## Request ids

Every trade carries a `client_request_id` of 8 to 100 characters (`A-Z a-z 0-9 _ -`). The SDK makes one when you give none.
Every exception of a trading call has it. A request id protects against a second trade only on the same connection.
