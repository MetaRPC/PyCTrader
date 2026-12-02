# Errors

`ApiException` has these fields:

| Field | Meaning |
| :-- | :-- |
| `code` | a stable reason such as `TERMINAL_INSTANCE_NOT_FOUND`, or the gRPC status name |
| `status_code` | the gRPC status |
| `message` | the text of the service |
| `client_request_id` | the id of the trade, on every exception of a trading call |
| `connection_id` | the connection of the call; keep it private |

`TradeOutcomeUnknown` is an `ApiException` with the code `TRADE_OUTCOME_UNKNOWN`. See [Trading safely](trading_safety.md).

| Code | What to do |
| :-- | :-- |
| `API_KEY_INVALID`, `API_KEY_REQUIRED`, `CONTRACTOR_NOT_FOUND` | check your API key |
| `API_KEY_READ_ONLY` | this key may not sign in, connect or trade |
| `INSUFFICIENT_FUNDS` | top up your balance |
| `GRANT_NOT_FOUND` | sign in again |
| `REAUTHENTICATION_REQUIRED`, `HTTP_401`, `HTTP_403` | the broker no longer accepts the sign-in: sign in again |
| `CH_ACCESS_TOKEN_INVALID`, `OA_AUTH_TOKEN_EXPIRED` | the same, from cTrader |
| `GRANT_LIMIT_REACHED` | too many sign-ins are stored for this key |
| `SESSION_LIMIT_REACHED` | too many open connections: disconnect some (trial: 3 per sign-in) |
| `CONNECTION_ID_IN_USE` | your own `id` already belongs to another account: use another GUID |
| `CONNECTION_ID_INVALID` | the connection id is not a GUID |
| `TERMINAL_INSTANCE_NOT_FOUND` | the connection is not known, disconnected or expired: connect again |
| `TRIAL_EXPIRED` | the trial time is over |
| `TRIAL_RATE_LIMITED`, `TRIAL_CAPACITY_REACHED` | too many trials just now: wait, or use an API key |
| `TRIAL_ACCOUNT_LIMIT` | this account used its trials of today |
| `SYMBOL_NOT_FOUND` | the name is not one of `symbols()` |
| `SYMBOL_AMBIGUOUS` | more than one instrument fits: use the exact name or the id |
| `AMBIGUOUS_REQUEST_ID` | the request id was used on several connections: give `connection_id` |
| `CONNECTION_REPLACED` | the connection was disconnected or opened for another account after you started this; nothing was sent |
| `ACCOUNT_CLOSED` | `close()` was called on this account object |
| `GRPC_STOPPED` | the gRPC library stopped working in this process, because an event loop was closed while calls were open: restart the program |
| `WRONG_EVENT_LOOP` | use one account object per event loop; nothing was sent |
| `POSITION_NOT_FOUND` | no open position has this id; nothing was sent |
| `POSITION_QUANTITY_UNAVAILABLE` | the size of the position is not known; nothing was sent |
| `RATE_LIMITED`, `AUTHORITY_BUSY` | wait a little |
| `PROVIDER_UNAVAILABLE`, `SERVICE_STARTING`, `AUTHORITY_UNAVAILABLE` | try a read again later; for a trade see [Trading safely](trading_safety.md) |
| `RECONNECT_UNSUPPORTED` | this broker link cannot be rebuilt |
| `STREAM_ENDED`, `STREAM_SILENT` | only in `on_reconnect`: the stream subscribes again |
| `TRADE_OUTCOME_UNKNOWN` | call `resolve_outcome` and check your positions |

Browser sign-in:

| Code | What to do |
| :-- | :-- |
| `OAUTH_PENDING` | not finished yet; the SDK keeps waiting |
| `OAUTH_RATE_LIMITED` | too many sign-ins were started; wait a minute |
| `OAUTH_ACCESS_DENIED` | the person declined |
| `OAUTH_STATE_INVALID`, `OAUTH_STATE_EXPIRED` | start a new sign-in |
| `OAUTH_EXCHANGE_FAILED`, `OAUTH_AUTHENTICATE_FAILED` | cTrader refused the sign-in: start a new one |
| `OAUTH_NOT_CONFIGURED`, `OAUTH_RETURN_URL_NOT_ALLOWED` | browser sign-in is not available on this server |
| `OAUTH_RESULT_INVALID` | the answer of the service was incomplete |

Wrong arguments raise `ValueError` or `TypeError` before anything is sent.

## What printing and logging show

| | API key | password, tokens | grant | full connection id |
| :-- | :-- | :-- | :-- | :-- |
| `print`, `repr`, `str`, `%s`, f-strings, structlog, loguru, `rich.print` of an account, service, sugar, stream, sign-in, error, command or request | no | no | no | no |
| `vars()` and JSON made from it; jsonpickle or pickle of an account, service, sugar or sign-in | no | no | no | no |
| pickle or jsonpickle of an error or a `TradeCommand` | no | no | no | **yes**: it is needed to find the trade again |
| `MessageToJson`, `MessageToDict` or pickle of a raw request or reply | no | **yes** | **yes** | **yes** |
| tools that read every attribute (`rich.inspect`, a debugger) | **yes** | no | **yes** | **yes** |
| tracebacks with local variables (loguru `diagnose=True`, Sentry) | **yes** | **yes** | **yes** | **yes** |

Switch off local variables in tracebacks where your program handles passwords.
