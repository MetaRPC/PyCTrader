from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class CommandState(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    COMMAND_STATE_UNSPECIFIED: _ClassVar[CommandState]
    ACCEPTED: _ClassVar[CommandState]
    DISPATCHING: _ClassVar[CommandState]
    SUBMITTED: _ClassVar[CommandState]
    COMPLETED: _ClassVar[CommandState]
    REJECTED: _ClassVar[CommandState]
    EXPIRED_BEFORE_DISPATCH: _ClassVar[CommandState]
    EXECUTION_UNKNOWN: _ClassVar[CommandState]
COMMAND_STATE_UNSPECIFIED: CommandState
ACCEPTED: CommandState
DISPATCHING: CommandState
SUBMITTED: CommandState
COMPLETED: CommandState
REJECTED: CommandState
EXPIRED_BEFORE_DISPATCH: CommandState
EXECUTION_UNKNOWN: CommandState

class DecimalValue(_message.Message):
    __slots__ = ("value",)
    VALUE_FIELD_NUMBER: _ClassVar[int]
    value: str
    def __init__(self, value: _Optional[str] = ...) -> None: ...

class Empty(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class AuthenticationRequest(_message.Message):
    __slots__ = ("access_token", "refresh_token", "email", "password", "server")
    ACCESS_TOKEN_FIELD_NUMBER: _ClassVar[int]
    REFRESH_TOKEN_FIELD_NUMBER: _ClassVar[int]
    EMAIL_FIELD_NUMBER: _ClassVar[int]
    PASSWORD_FIELD_NUMBER: _ClassVar[int]
    SERVER_FIELD_NUMBER: _ClassVar[int]
    access_token: str
    refresh_token: str
    email: str
    password: str
    server: str
    def __init__(self, access_token: _Optional[str] = ..., refresh_token: _Optional[str] = ..., email: _Optional[str] = ..., password: _Optional[str] = ..., server: _Optional[str] = ...) -> None: ...

class ProviderAccount(_message.Message):
    __slots__ = ("account_id", "account_number", "name", "currency", "live")
    ACCOUNT_ID_FIELD_NUMBER: _ClassVar[int]
    ACCOUNT_NUMBER_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    CURRENCY_FIELD_NUMBER: _ClassVar[int]
    LIVE_FIELD_NUMBER: _ClassVar[int]
    account_id: str
    account_number: str
    name: str
    currency: str
    live: bool
    def __init__(self, account_id: _Optional[str] = ..., account_number: _Optional[str] = ..., name: _Optional[str] = ..., currency: _Optional[str] = ..., live: bool = ...) -> None: ...

class AuthenticationReply(_message.Message):
    __slots__ = ("grant_id", "accounts")
    GRANT_ID_FIELD_NUMBER: _ClassVar[int]
    ACCOUNTS_FIELD_NUMBER: _ClassVar[int]
    grant_id: str
    accounts: _containers.RepeatedCompositeFieldContainer[ProviderAccount]
    def __init__(self, grant_id: _Optional[str] = ..., accounts: _Optional[_Iterable[_Union[ProviderAccount, _Mapping]]] = ...) -> None: ...

class ConnectRequest(_message.Message):
    __slots__ = ("grant_id", "account_id")
    GRANT_ID_FIELD_NUMBER: _ClassVar[int]
    ACCOUNT_ID_FIELD_NUMBER: _ClassVar[int]
    grant_id: str
    account_id: str
    def __init__(self, grant_id: _Optional[str] = ..., account_id: _Optional[str] = ...) -> None: ...

class ConnectionData(_message.Message):
    __slots__ = ("id", "account_id", "environment", "created_ms", "expires_ms")
    ID_FIELD_NUMBER: _ClassVar[int]
    ACCOUNT_ID_FIELD_NUMBER: _ClassVar[int]
    ENVIRONMENT_FIELD_NUMBER: _ClassVar[int]
    CREATED_MS_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_MS_FIELD_NUMBER: _ClassVar[int]
    id: str
    account_id: str
    environment: str
    created_ms: int
    expires_ms: int
    def __init__(self, id: _Optional[str] = ..., account_id: _Optional[str] = ..., environment: _Optional[str] = ..., created_ms: _Optional[int] = ..., expires_ms: _Optional[int] = ...) -> None: ...

class ConnectionReply(_message.Message):
    __slots__ = ("data",)
    DATA_FIELD_NUMBER: _ClassVar[int]
    data: ConnectionData
    def __init__(self, data: _Optional[_Union[ConnectionData, _Mapping]] = ...) -> None: ...

class ReconnectRequest(_message.Message):
    __slots__ = ("force_reconnection",)
    FORCE_RECONNECTION_FIELD_NUMBER: _ClassVar[int]
    force_reconnection: bool
    def __init__(self, force_reconnection: bool = ...) -> None: ...

class ReconnectData(_message.Message):
    __slots__ = ("id", "account_id", "environment", "created_ms", "expires_ms", "link_was_alive", "link_was_recreated", "tokens_refreshed", "throttled", "completed_ms", "retry_after_ms", "actions")
    ID_FIELD_NUMBER: _ClassVar[int]
    ACCOUNT_ID_FIELD_NUMBER: _ClassVar[int]
    ENVIRONMENT_FIELD_NUMBER: _ClassVar[int]
    CREATED_MS_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_MS_FIELD_NUMBER: _ClassVar[int]
    LINK_WAS_ALIVE_FIELD_NUMBER: _ClassVar[int]
    LINK_WAS_RECREATED_FIELD_NUMBER: _ClassVar[int]
    TOKENS_REFRESHED_FIELD_NUMBER: _ClassVar[int]
    THROTTLED_FIELD_NUMBER: _ClassVar[int]
    COMPLETED_MS_FIELD_NUMBER: _ClassVar[int]
    RETRY_AFTER_MS_FIELD_NUMBER: _ClassVar[int]
    ACTIONS_FIELD_NUMBER: _ClassVar[int]
    id: str
    account_id: str
    environment: str
    created_ms: int
    expires_ms: int
    link_was_alive: bool
    link_was_recreated: bool
    tokens_refreshed: bool
    throttled: bool
    completed_ms: int
    retry_after_ms: int
    actions: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, id: _Optional[str] = ..., account_id: _Optional[str] = ..., environment: _Optional[str] = ..., created_ms: _Optional[int] = ..., expires_ms: _Optional[int] = ..., link_was_alive: bool = ..., link_was_recreated: bool = ..., tokens_refreshed: bool = ..., throttled: bool = ..., completed_ms: _Optional[int] = ..., retry_after_ms: _Optional[int] = ..., actions: _Optional[_Iterable[str]] = ...) -> None: ...

class ReconnectReply(_message.Message):
    __slots__ = ("data",)
    DATA_FIELD_NUMBER: _ClassVar[int]
    data: ReconnectData
    def __init__(self, data: _Optional[_Union[ReconnectData, _Mapping]] = ...) -> None: ...

class AccountSummaryReply(_message.Message):
    __slots__ = ("account_id", "currency", "balance", "equity", "margin", "free_margin", "profit", "margin_level", "leverage", "account_number", "name")
    ACCOUNT_ID_FIELD_NUMBER: _ClassVar[int]
    CURRENCY_FIELD_NUMBER: _ClassVar[int]
    BALANCE_FIELD_NUMBER: _ClassVar[int]
    EQUITY_FIELD_NUMBER: _ClassVar[int]
    MARGIN_FIELD_NUMBER: _ClassVar[int]
    FREE_MARGIN_FIELD_NUMBER: _ClassVar[int]
    PROFIT_FIELD_NUMBER: _ClassVar[int]
    MARGIN_LEVEL_FIELD_NUMBER: _ClassVar[int]
    LEVERAGE_FIELD_NUMBER: _ClassVar[int]
    ACCOUNT_NUMBER_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    account_id: str
    currency: str
    balance: DecimalValue
    equity: DecimalValue
    margin: DecimalValue
    free_margin: DecimalValue
    profit: DecimalValue
    margin_level: DecimalValue
    leverage: DecimalValue
    account_number: str
    name: str
    def __init__(self, account_id: _Optional[str] = ..., currency: _Optional[str] = ..., balance: _Optional[_Union[DecimalValue, _Mapping]] = ..., equity: _Optional[_Union[DecimalValue, _Mapping]] = ..., margin: _Optional[_Union[DecimalValue, _Mapping]] = ..., free_margin: _Optional[_Union[DecimalValue, _Mapping]] = ..., profit: _Optional[_Union[DecimalValue, _Mapping]] = ..., margin_level: _Optional[_Union[DecimalValue, _Mapping]] = ..., leverage: _Optional[_Union[DecimalValue, _Mapping]] = ..., account_number: _Optional[str] = ..., name: _Optional[str] = ...) -> None: ...

class Instrument(_message.Message):
    __slots__ = ("id", "name", "digits", "min_quantity", "max_quantity", "quantity_step", "lot_size", "info_route_id", "trade_route_id", "tick_size", "tick_value", "base_currency", "quote_currency", "swap_long", "swap_short", "category", "trading_enabled")
    ID_FIELD_NUMBER: _ClassVar[int]
    NAME_FIELD_NUMBER: _ClassVar[int]
    DIGITS_FIELD_NUMBER: _ClassVar[int]
    MIN_QUANTITY_FIELD_NUMBER: _ClassVar[int]
    MAX_QUANTITY_FIELD_NUMBER: _ClassVar[int]
    QUANTITY_STEP_FIELD_NUMBER: _ClassVar[int]
    LOT_SIZE_FIELD_NUMBER: _ClassVar[int]
    INFO_ROUTE_ID_FIELD_NUMBER: _ClassVar[int]
    TRADE_ROUTE_ID_FIELD_NUMBER: _ClassVar[int]
    TICK_SIZE_FIELD_NUMBER: _ClassVar[int]
    TICK_VALUE_FIELD_NUMBER: _ClassVar[int]
    BASE_CURRENCY_FIELD_NUMBER: _ClassVar[int]
    QUOTE_CURRENCY_FIELD_NUMBER: _ClassVar[int]
    SWAP_LONG_FIELD_NUMBER: _ClassVar[int]
    SWAP_SHORT_FIELD_NUMBER: _ClassVar[int]
    CATEGORY_FIELD_NUMBER: _ClassVar[int]
    TRADING_ENABLED_FIELD_NUMBER: _ClassVar[int]
    id: str
    name: str
    digits: int
    min_quantity: DecimalValue
    max_quantity: DecimalValue
    quantity_step: DecimalValue
    lot_size: DecimalValue
    info_route_id: str
    trade_route_id: str
    tick_size: DecimalValue
    tick_value: DecimalValue
    base_currency: str
    quote_currency: str
    swap_long: DecimalValue
    swap_short: DecimalValue
    category: str
    trading_enabled: bool
    def __init__(self, id: _Optional[str] = ..., name: _Optional[str] = ..., digits: _Optional[int] = ..., min_quantity: _Optional[_Union[DecimalValue, _Mapping]] = ..., max_quantity: _Optional[_Union[DecimalValue, _Mapping]] = ..., quantity_step: _Optional[_Union[DecimalValue, _Mapping]] = ..., lot_size: _Optional[_Union[DecimalValue, _Mapping]] = ..., info_route_id: _Optional[str] = ..., trade_route_id: _Optional[str] = ..., tick_size: _Optional[_Union[DecimalValue, _Mapping]] = ..., tick_value: _Optional[_Union[DecimalValue, _Mapping]] = ..., base_currency: _Optional[str] = ..., quote_currency: _Optional[str] = ..., swap_long: _Optional[_Union[DecimalValue, _Mapping]] = ..., swap_short: _Optional[_Union[DecimalValue, _Mapping]] = ..., category: _Optional[str] = ..., trading_enabled: bool = ...) -> None: ...

class InstrumentsReply(_message.Message):
    __slots__ = ("instruments",)
    INSTRUMENTS_FIELD_NUMBER: _ClassVar[int]
    instruments: _containers.RepeatedCompositeFieldContainer[Instrument]
    def __init__(self, instruments: _Optional[_Iterable[_Union[Instrument, _Mapping]]] = ...) -> None: ...

class SymbolRequest(_message.Message):
    __slots__ = ("symbol_id",)
    SYMBOL_ID_FIELD_NUMBER: _ClassVar[int]
    symbol_id: str
    def __init__(self, symbol_id: _Optional[str] = ...) -> None: ...

class Quote(_message.Message):
    __slots__ = ("symbol_id", "bid", "ask", "timestamp_ms")
    SYMBOL_ID_FIELD_NUMBER: _ClassVar[int]
    BID_FIELD_NUMBER: _ClassVar[int]
    ASK_FIELD_NUMBER: _ClassVar[int]
    TIMESTAMP_MS_FIELD_NUMBER: _ClassVar[int]
    symbol_id: str
    bid: DecimalValue
    ask: DecimalValue
    timestamp_ms: int
    def __init__(self, symbol_id: _Optional[str] = ..., bid: _Optional[_Union[DecimalValue, _Mapping]] = ..., ask: _Optional[_Union[DecimalValue, _Mapping]] = ..., timestamp_ms: _Optional[int] = ...) -> None: ...

class Position(_message.Message):
    __slots__ = ("id", "symbol_id", "side", "quantity", "price", "stop_loss", "take_profit", "stop_loss_order_id", "take_profit_order_id", "opened_ms", "comment", "profit", "swap", "commission", "margin", "current_price")
    ID_FIELD_NUMBER: _ClassVar[int]
    SYMBOL_ID_FIELD_NUMBER: _ClassVar[int]
    SIDE_FIELD_NUMBER: _ClassVar[int]
    QUANTITY_FIELD_NUMBER: _ClassVar[int]
    PRICE_FIELD_NUMBER: _ClassVar[int]
    STOP_LOSS_FIELD_NUMBER: _ClassVar[int]
    TAKE_PROFIT_FIELD_NUMBER: _ClassVar[int]
    STOP_LOSS_ORDER_ID_FIELD_NUMBER: _ClassVar[int]
    TAKE_PROFIT_ORDER_ID_FIELD_NUMBER: _ClassVar[int]
    OPENED_MS_FIELD_NUMBER: _ClassVar[int]
    COMMENT_FIELD_NUMBER: _ClassVar[int]
    PROFIT_FIELD_NUMBER: _ClassVar[int]
    SWAP_FIELD_NUMBER: _ClassVar[int]
    COMMISSION_FIELD_NUMBER: _ClassVar[int]
    MARGIN_FIELD_NUMBER: _ClassVar[int]
    CURRENT_PRICE_FIELD_NUMBER: _ClassVar[int]
    id: str
    symbol_id: str
    side: str
    quantity: DecimalValue
    price: DecimalValue
    stop_loss: DecimalValue
    take_profit: DecimalValue
    stop_loss_order_id: str
    take_profit_order_id: str
    opened_ms: int
    comment: str
    profit: DecimalValue
    swap: DecimalValue
    commission: DecimalValue
    margin: DecimalValue
    current_price: DecimalValue
    def __init__(self, id: _Optional[str] = ..., symbol_id: _Optional[str] = ..., side: _Optional[str] = ..., quantity: _Optional[_Union[DecimalValue, _Mapping]] = ..., price: _Optional[_Union[DecimalValue, _Mapping]] = ..., stop_loss: _Optional[_Union[DecimalValue, _Mapping]] = ..., take_profit: _Optional[_Union[DecimalValue, _Mapping]] = ..., stop_loss_order_id: _Optional[str] = ..., take_profit_order_id: _Optional[str] = ..., opened_ms: _Optional[int] = ..., comment: _Optional[str] = ..., profit: _Optional[_Union[DecimalValue, _Mapping]] = ..., swap: _Optional[_Union[DecimalValue, _Mapping]] = ..., commission: _Optional[_Union[DecimalValue, _Mapping]] = ..., margin: _Optional[_Union[DecimalValue, _Mapping]] = ..., current_price: _Optional[_Union[DecimalValue, _Mapping]] = ...) -> None: ...

class Order(_message.Message):
    __slots__ = ("id", "symbol_id", "side", "type", "status", "quantity", "price", "position_id", "correlation_id", "stop_loss", "take_profit", "opened_ms")
    ID_FIELD_NUMBER: _ClassVar[int]
    SYMBOL_ID_FIELD_NUMBER: _ClassVar[int]
    SIDE_FIELD_NUMBER: _ClassVar[int]
    TYPE_FIELD_NUMBER: _ClassVar[int]
    STATUS_FIELD_NUMBER: _ClassVar[int]
    QUANTITY_FIELD_NUMBER: _ClassVar[int]
    PRICE_FIELD_NUMBER: _ClassVar[int]
    POSITION_ID_FIELD_NUMBER: _ClassVar[int]
    CORRELATION_ID_FIELD_NUMBER: _ClassVar[int]
    STOP_LOSS_FIELD_NUMBER: _ClassVar[int]
    TAKE_PROFIT_FIELD_NUMBER: _ClassVar[int]
    OPENED_MS_FIELD_NUMBER: _ClassVar[int]
    id: str
    symbol_id: str
    side: str
    type: str
    status: str
    quantity: DecimalValue
    price: DecimalValue
    position_id: str
    correlation_id: str
    stop_loss: DecimalValue
    take_profit: DecimalValue
    opened_ms: int
    def __init__(self, id: _Optional[str] = ..., symbol_id: _Optional[str] = ..., side: _Optional[str] = ..., type: _Optional[str] = ..., status: _Optional[str] = ..., quantity: _Optional[_Union[DecimalValue, _Mapping]] = ..., price: _Optional[_Union[DecimalValue, _Mapping]] = ..., position_id: _Optional[str] = ..., correlation_id: _Optional[str] = ..., stop_loss: _Optional[_Union[DecimalValue, _Mapping]] = ..., take_profit: _Optional[_Union[DecimalValue, _Mapping]] = ..., opened_ms: _Optional[int] = ...) -> None: ...

class Snapshot(_message.Message):
    __slots__ = ("positions", "orders", "timestamp_ms")
    POSITIONS_FIELD_NUMBER: _ClassVar[int]
    ORDERS_FIELD_NUMBER: _ClassVar[int]
    TIMESTAMP_MS_FIELD_NUMBER: _ClassVar[int]
    positions: _containers.RepeatedCompositeFieldContainer[Position]
    orders: _containers.RepeatedCompositeFieldContainer[Order]
    timestamp_ms: int
    def __init__(self, positions: _Optional[_Iterable[_Union[Position, _Mapping]]] = ..., orders: _Optional[_Iterable[_Union[Order, _Mapping]]] = ..., timestamp_ms: _Optional[int] = ...) -> None: ...

class PlaceOrderRequest(_message.Message):
    __slots__ = ("client_request_id", "symbol_id", "side", "type", "quantity", "price", "stop_loss", "take_profit")
    CLIENT_REQUEST_ID_FIELD_NUMBER: _ClassVar[int]
    SYMBOL_ID_FIELD_NUMBER: _ClassVar[int]
    SIDE_FIELD_NUMBER: _ClassVar[int]
    TYPE_FIELD_NUMBER: _ClassVar[int]
    QUANTITY_FIELD_NUMBER: _ClassVar[int]
    PRICE_FIELD_NUMBER: _ClassVar[int]
    STOP_LOSS_FIELD_NUMBER: _ClassVar[int]
    TAKE_PROFIT_FIELD_NUMBER: _ClassVar[int]
    client_request_id: str
    symbol_id: str
    side: str
    type: str
    quantity: DecimalValue
    price: DecimalValue
    stop_loss: DecimalValue
    take_profit: DecimalValue
    def __init__(self, client_request_id: _Optional[str] = ..., symbol_id: _Optional[str] = ..., side: _Optional[str] = ..., type: _Optional[str] = ..., quantity: _Optional[_Union[DecimalValue, _Mapping]] = ..., price: _Optional[_Union[DecimalValue, _Mapping]] = ..., stop_loss: _Optional[_Union[DecimalValue, _Mapping]] = ..., take_profit: _Optional[_Union[DecimalValue, _Mapping]] = ...) -> None: ...

class CancelOrderRequest(_message.Message):
    __slots__ = ("client_request_id", "order_id")
    CLIENT_REQUEST_ID_FIELD_NUMBER: _ClassVar[int]
    ORDER_ID_FIELD_NUMBER: _ClassVar[int]
    client_request_id: str
    order_id: str
    def __init__(self, client_request_id: _Optional[str] = ..., order_id: _Optional[str] = ...) -> None: ...

class ModifyOrderRequest(_message.Message):
    __slots__ = ("client_request_id", "order_id", "quantity", "price", "stop_loss", "take_profit")
    CLIENT_REQUEST_ID_FIELD_NUMBER: _ClassVar[int]
    ORDER_ID_FIELD_NUMBER: _ClassVar[int]
    QUANTITY_FIELD_NUMBER: _ClassVar[int]
    PRICE_FIELD_NUMBER: _ClassVar[int]
    STOP_LOSS_FIELD_NUMBER: _ClassVar[int]
    TAKE_PROFIT_FIELD_NUMBER: _ClassVar[int]
    client_request_id: str
    order_id: str
    quantity: DecimalValue
    price: DecimalValue
    stop_loss: ProtectionChange
    take_profit: ProtectionChange
    def __init__(self, client_request_id: _Optional[str] = ..., order_id: _Optional[str] = ..., quantity: _Optional[_Union[DecimalValue, _Mapping]] = ..., price: _Optional[_Union[DecimalValue, _Mapping]] = ..., stop_loss: _Optional[_Union[ProtectionChange, _Mapping]] = ..., take_profit: _Optional[_Union[ProtectionChange, _Mapping]] = ...) -> None: ...

class ClosePositionRequest(_message.Message):
    __slots__ = ("client_request_id", "position_id", "quantity")
    CLIENT_REQUEST_ID_FIELD_NUMBER: _ClassVar[int]
    POSITION_ID_FIELD_NUMBER: _ClassVar[int]
    QUANTITY_FIELD_NUMBER: _ClassVar[int]
    client_request_id: str
    position_id: str
    quantity: DecimalValue
    def __init__(self, client_request_id: _Optional[str] = ..., position_id: _Optional[str] = ..., quantity: _Optional[_Union[DecimalValue, _Mapping]] = ...) -> None: ...

class ProtectionChange(_message.Message):
    __slots__ = ("value", "clear")
    VALUE_FIELD_NUMBER: _ClassVar[int]
    CLEAR_FIELD_NUMBER: _ClassVar[int]
    value: DecimalValue
    clear: bool
    def __init__(self, value: _Optional[_Union[DecimalValue, _Mapping]] = ..., clear: bool = ...) -> None: ...

class ModifyPositionRequest(_message.Message):
    __slots__ = ("client_request_id", "position_id", "stop_loss", "take_profit")
    CLIENT_REQUEST_ID_FIELD_NUMBER: _ClassVar[int]
    POSITION_ID_FIELD_NUMBER: _ClassVar[int]
    STOP_LOSS_FIELD_NUMBER: _ClassVar[int]
    TAKE_PROFIT_FIELD_NUMBER: _ClassVar[int]
    client_request_id: str
    position_id: str
    stop_loss: ProtectionChange
    take_profit: ProtectionChange
    def __init__(self, client_request_id: _Optional[str] = ..., position_id: _Optional[str] = ..., stop_loss: _Optional[_Union[ProtectionChange, _Mapping]] = ..., take_profit: _Optional[_Union[ProtectionChange, _Mapping]] = ...) -> None: ...

class Command(_message.Message):
    __slots__ = ("client_request_id", "operation", "state", "correlation_id", "order_id", "position_id", "error_code", "updated_ms", "created_ms", "confirmed_position", "confirmed_order")
    CLIENT_REQUEST_ID_FIELD_NUMBER: _ClassVar[int]
    OPERATION_FIELD_NUMBER: _ClassVar[int]
    STATE_FIELD_NUMBER: _ClassVar[int]
    CORRELATION_ID_FIELD_NUMBER: _ClassVar[int]
    ORDER_ID_FIELD_NUMBER: _ClassVar[int]
    POSITION_ID_FIELD_NUMBER: _ClassVar[int]
    ERROR_CODE_FIELD_NUMBER: _ClassVar[int]
    UPDATED_MS_FIELD_NUMBER: _ClassVar[int]
    CREATED_MS_FIELD_NUMBER: _ClassVar[int]
    CONFIRMED_POSITION_FIELD_NUMBER: _ClassVar[int]
    CONFIRMED_ORDER_FIELD_NUMBER: _ClassVar[int]
    client_request_id: str
    operation: str
    state: CommandState
    correlation_id: str
    order_id: str
    position_id: str
    error_code: str
    updated_ms: int
    created_ms: int
    confirmed_position: Position
    confirmed_order: Order
    def __init__(self, client_request_id: _Optional[str] = ..., operation: _Optional[str] = ..., state: _Optional[_Union[CommandState, str]] = ..., correlation_id: _Optional[str] = ..., order_id: _Optional[str] = ..., position_id: _Optional[str] = ..., error_code: _Optional[str] = ..., updated_ms: _Optional[int] = ..., created_ms: _Optional[int] = ..., confirmed_position: _Optional[_Union[Position, _Mapping]] = ..., confirmed_order: _Optional[_Union[Order, _Mapping]] = ...) -> None: ...

class GetCommandRequest(_message.Message):
    __slots__ = ("client_request_id", "operation")
    CLIENT_REQUEST_ID_FIELD_NUMBER: _ClassVar[int]
    OPERATION_FIELD_NUMBER: _ClassVar[int]
    client_request_id: str
    operation: str
    def __init__(self, client_request_id: _Optional[str] = ..., operation: _Optional[str] = ...) -> None: ...

class HistoryRequest(_message.Message):
    __slots__ = ("from_ms", "to_ms", "limit")
    FROM_MS_FIELD_NUMBER: _ClassVar[int]
    TO_MS_FIELD_NUMBER: _ClassVar[int]
    LIMIT_FIELD_NUMBER: _ClassVar[int]
    from_ms: int
    to_ms: int
    limit: int
    def __init__(self, from_ms: _Optional[int] = ..., to_ms: _Optional[int] = ..., limit: _Optional[int] = ...) -> None: ...

class Deal(_message.Message):
    __slots__ = ("id", "order_id", "position_id", "symbol_id", "side", "quantity", "price", "timestamp_ms", "profit", "commission", "swap", "entry")
    ID_FIELD_NUMBER: _ClassVar[int]
    ORDER_ID_FIELD_NUMBER: _ClassVar[int]
    POSITION_ID_FIELD_NUMBER: _ClassVar[int]
    SYMBOL_ID_FIELD_NUMBER: _ClassVar[int]
    SIDE_FIELD_NUMBER: _ClassVar[int]
    QUANTITY_FIELD_NUMBER: _ClassVar[int]
    PRICE_FIELD_NUMBER: _ClassVar[int]
    TIMESTAMP_MS_FIELD_NUMBER: _ClassVar[int]
    PROFIT_FIELD_NUMBER: _ClassVar[int]
    COMMISSION_FIELD_NUMBER: _ClassVar[int]
    SWAP_FIELD_NUMBER: _ClassVar[int]
    ENTRY_FIELD_NUMBER: _ClassVar[int]
    id: str
    order_id: str
    position_id: str
    symbol_id: str
    side: str
    quantity: DecimalValue
    price: DecimalValue
    timestamp_ms: int
    profit: DecimalValue
    commission: DecimalValue
    swap: DecimalValue
    entry: str
    def __init__(self, id: _Optional[str] = ..., order_id: _Optional[str] = ..., position_id: _Optional[str] = ..., symbol_id: _Optional[str] = ..., side: _Optional[str] = ..., quantity: _Optional[_Union[DecimalValue, _Mapping]] = ..., price: _Optional[_Union[DecimalValue, _Mapping]] = ..., timestamp_ms: _Optional[int] = ..., profit: _Optional[_Union[DecimalValue, _Mapping]] = ..., commission: _Optional[_Union[DecimalValue, _Mapping]] = ..., swap: _Optional[_Union[DecimalValue, _Mapping]] = ..., entry: _Optional[str] = ...) -> None: ...

class HistoryReply(_message.Message):
    __slots__ = ("deals", "has_more", "coverage")
    DEALS_FIELD_NUMBER: _ClassVar[int]
    HAS_MORE_FIELD_NUMBER: _ClassVar[int]
    COVERAGE_FIELD_NUMBER: _ClassVar[int]
    deals: _containers.RepeatedCompositeFieldContainer[Deal]
    has_more: bool
    coverage: str
    def __init__(self, deals: _Optional[_Iterable[_Union[Deal, _Mapping]]] = ..., has_more: bool = ..., coverage: _Optional[str] = ...) -> None: ...

class BalanceOperation(_message.Message):
    __slots__ = ("id", "timestamp_ms", "type", "amount", "balance", "cash_flow", "note")
    ID_FIELD_NUMBER: _ClassVar[int]
    TIMESTAMP_MS_FIELD_NUMBER: _ClassVar[int]
    TYPE_FIELD_NUMBER: _ClassVar[int]
    AMOUNT_FIELD_NUMBER: _ClassVar[int]
    BALANCE_FIELD_NUMBER: _ClassVar[int]
    CASH_FLOW_FIELD_NUMBER: _ClassVar[int]
    NOTE_FIELD_NUMBER: _ClassVar[int]
    id: str
    timestamp_ms: int
    type: str
    amount: DecimalValue
    balance: DecimalValue
    cash_flow: bool
    note: str
    def __init__(self, id: _Optional[str] = ..., timestamp_ms: _Optional[int] = ..., type: _Optional[str] = ..., amount: _Optional[_Union[DecimalValue, _Mapping]] = ..., balance: _Optional[_Union[DecimalValue, _Mapping]] = ..., cash_flow: bool = ..., note: _Optional[str] = ...) -> None: ...

class BalanceOperationsReply(_message.Message):
    __slots__ = ("operations",)
    OPERATIONS_FIELD_NUMBER: _ClassVar[int]
    operations: _containers.RepeatedCompositeFieldContainer[BalanceOperation]
    def __init__(self, operations: _Optional[_Iterable[_Union[BalanceOperation, _Mapping]]] = ...) -> None: ...

class BarsRequest(_message.Message):
    __slots__ = ("symbol_id", "period", "from_ms", "to_ms", "limit")
    SYMBOL_ID_FIELD_NUMBER: _ClassVar[int]
    PERIOD_FIELD_NUMBER: _ClassVar[int]
    FROM_MS_FIELD_NUMBER: _ClassVar[int]
    TO_MS_FIELD_NUMBER: _ClassVar[int]
    LIMIT_FIELD_NUMBER: _ClassVar[int]
    symbol_id: str
    period: str
    from_ms: int
    to_ms: int
    limit: int
    def __init__(self, symbol_id: _Optional[str] = ..., period: _Optional[str] = ..., from_ms: _Optional[int] = ..., to_ms: _Optional[int] = ..., limit: _Optional[int] = ...) -> None: ...

class Bar(_message.Message):
    __slots__ = ("timestamp_ms", "open", "high", "low", "close", "volume")
    TIMESTAMP_MS_FIELD_NUMBER: _ClassVar[int]
    OPEN_FIELD_NUMBER: _ClassVar[int]
    HIGH_FIELD_NUMBER: _ClassVar[int]
    LOW_FIELD_NUMBER: _ClassVar[int]
    CLOSE_FIELD_NUMBER: _ClassVar[int]
    VOLUME_FIELD_NUMBER: _ClassVar[int]
    timestamp_ms: int
    open: DecimalValue
    high: DecimalValue
    low: DecimalValue
    close: DecimalValue
    volume: str
    def __init__(self, timestamp_ms: _Optional[int] = ..., open: _Optional[_Union[DecimalValue, _Mapping]] = ..., high: _Optional[_Union[DecimalValue, _Mapping]] = ..., low: _Optional[_Union[DecimalValue, _Mapping]] = ..., close: _Optional[_Union[DecimalValue, _Mapping]] = ..., volume: _Optional[str] = ...) -> None: ...

class BarsReply(_message.Message):
    __slots__ = ("bars", "has_more")
    BARS_FIELD_NUMBER: _ClassVar[int]
    HAS_MORE_FIELD_NUMBER: _ClassVar[int]
    bars: _containers.RepeatedCompositeFieldContainer[Bar]
    has_more: bool
    def __init__(self, bars: _Optional[_Iterable[_Union[Bar, _Mapping]]] = ..., has_more: bool = ...) -> None: ...

class SubscribeRequest(_message.Message):
    __slots__ = ("symbol_ids",)
    SYMBOL_IDS_FIELD_NUMBER: _ClassVar[int]
    symbol_ids: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, symbol_ids: _Optional[_Iterable[str]] = ...) -> None: ...

class StreamEvent(_message.Message):
    __slots__ = ("sequence", "kind", "delivery", "snapshot", "quote", "timestamp_ms", "account")
    SEQUENCE_FIELD_NUMBER: _ClassVar[int]
    KIND_FIELD_NUMBER: _ClassVar[int]
    DELIVERY_FIELD_NUMBER: _ClassVar[int]
    SNAPSHOT_FIELD_NUMBER: _ClassVar[int]
    QUOTE_FIELD_NUMBER: _ClassVar[int]
    TIMESTAMP_MS_FIELD_NUMBER: _ClassVar[int]
    ACCOUNT_FIELD_NUMBER: _ClassVar[int]
    sequence: int
    kind: str
    delivery: str
    snapshot: Snapshot
    quote: Quote
    timestamp_ms: int
    account: AccountSummaryReply
    def __init__(self, sequence: _Optional[int] = ..., kind: _Optional[str] = ..., delivery: _Optional[str] = ..., snapshot: _Optional[_Union[Snapshot, _Mapping]] = ..., quote: _Optional[_Union[Quote, _Mapping]] = ..., timestamp_ms: _Optional[int] = ..., account: _Optional[_Union[AccountSummaryReply, _Mapping]] = ...) -> None: ...

class RequiredMarginRequest(_message.Message):
    __slots__ = ("symbol_id", "side", "quantity")
    SYMBOL_ID_FIELD_NUMBER: _ClassVar[int]
    SIDE_FIELD_NUMBER: _ClassVar[int]
    QUANTITY_FIELD_NUMBER: _ClassVar[int]
    symbol_id: str
    side: str
    quantity: DecimalValue
    def __init__(self, symbol_id: _Optional[str] = ..., side: _Optional[str] = ..., quantity: _Optional[_Union[DecimalValue, _Mapping]] = ...) -> None: ...

class RequiredMarginReply(_message.Message):
    __slots__ = ("margin", "currency", "source")
    MARGIN_FIELD_NUMBER: _ClassVar[int]
    CURRENCY_FIELD_NUMBER: _ClassVar[int]
    SOURCE_FIELD_NUMBER: _ClassVar[int]
    margin: DecimalValue
    currency: str
    source: str
    def __init__(self, margin: _Optional[_Union[DecimalValue, _Mapping]] = ..., currency: _Optional[str] = ..., source: _Optional[str] = ...) -> None: ...

class JournalEntry(_message.Message):
    __slots__ = ("timestamp_ms", "kind", "message", "code")
    TIMESTAMP_MS_FIELD_NUMBER: _ClassVar[int]
    KIND_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    CODE_FIELD_NUMBER: _ClassVar[int]
    timestamp_ms: int
    kind: str
    message: str
    code: str
    def __init__(self, timestamp_ms: _Optional[int] = ..., kind: _Optional[str] = ..., message: _Optional[str] = ..., code: _Optional[str] = ...) -> None: ...

class JournalReply(_message.Message):
    __slots__ = ("entries",)
    ENTRIES_FIELD_NUMBER: _ClassVar[int]
    entries: _containers.RepeatedCompositeFieldContainer[JournalEntry]
    def __init__(self, entries: _Optional[_Iterable[_Union[JournalEntry, _Mapping]]] = ...) -> None: ...

class CapabilitiesReply(_message.Message):
    __slots__ = ("provider", "environment", "quote_delivery", "trade_delivery", "order_types", "quantity_unit", "live_verified", "quantity_mapping_verified", "configuration_status", "features")
    PROVIDER_FIELD_NUMBER: _ClassVar[int]
    ENVIRONMENT_FIELD_NUMBER: _ClassVar[int]
    QUOTE_DELIVERY_FIELD_NUMBER: _ClassVar[int]
    TRADE_DELIVERY_FIELD_NUMBER: _ClassVar[int]
    ORDER_TYPES_FIELD_NUMBER: _ClassVar[int]
    QUANTITY_UNIT_FIELD_NUMBER: _ClassVar[int]
    LIVE_VERIFIED_FIELD_NUMBER: _ClassVar[int]
    QUANTITY_MAPPING_VERIFIED_FIELD_NUMBER: _ClassVar[int]
    CONFIGURATION_STATUS_FIELD_NUMBER: _ClassVar[int]
    FEATURES_FIELD_NUMBER: _ClassVar[int]
    provider: str
    environment: str
    quote_delivery: str
    trade_delivery: str
    order_types: _containers.RepeatedScalarFieldContainer[str]
    quantity_unit: str
    live_verified: bool
    quantity_mapping_verified: bool
    configuration_status: str
    features: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, provider: _Optional[str] = ..., environment: _Optional[str] = ..., quote_delivery: _Optional[str] = ..., trade_delivery: _Optional[str] = ..., order_types: _Optional[_Iterable[str]] = ..., quantity_unit: _Optional[str] = ..., live_verified: bool = ..., quantity_mapping_verified: bool = ..., configuration_status: _Optional[str] = ..., features: _Optional[_Iterable[str]] = ...) -> None: ...
