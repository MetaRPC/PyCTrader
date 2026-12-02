# PyCTrader

Python SDK for the MetaRPC CTrader API. It reads accounts, streams prices and trades over gRPC, so you run no trading terminal.

!!! warning "Demo accounts only for now"
    The production service currently accepts CTrader demo accounts, not live ones.

!!! danger "Money warning"
    An open connection is billed until you disconnect it. The first hour is the minimum.
    Closing the program does not stop it. Always call `disconnect_all` in a `finally` block.

The endpoint is `ct.mrpc.pro:443` (gRPC over TLS).

| Page | What you find there |
| :-- | :-- |
| [Getting started](getting_started.md) | install, sign in, first read, billing, trial |
| [CTraderAccount](account.md) | one method per API call |
| [CTraderService](service.md) | `Decimal` values, symbol names, waiting for results |
| [CTraderSugar](sugar.md) | one-line trading |
| [Trading safely](trading_safety.md) | send, wait, find the position, protect, close; lost answers |
| [Streaming](streaming.md) | live prices, positions and account figures |
| [Errors](errors.md) | `ApiException` and its codes |
