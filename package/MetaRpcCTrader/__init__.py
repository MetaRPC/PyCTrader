"""Python SDK for the MetaRPC CTrader API."""
from . import ctrader_pb2, ctrader_pb2_grpc
from .helpers.ctrader_account import CTraderAccount, CTraderSignIn
from .helpers.ctrader_service import BidAsk, TradeResult, CTraderService
from .helpers.ctrader_sugar import ALL, CloseResult, CTraderSugar
from .helpers.errors import ApiException, TradeOutcomeUnknown
from .helpers.stream import EventStream
from .helpers.values import TradeCommand, dec, to_decimal

__version__ = "0.1.0"


def _hide(kind, *secrets):
    """print(), str(), repr() and logging of a message with secrets do not show them. ``MessageToJson`` and the fields themselves still do."""
    def text(self):
        parts = []
        for field, value in self.ListFields():
            shown = "***" if field.name in secrets else repr(value) if not hasattr(value, "ListFields") else text_of(value)
            parts.append(f"{field.name}={shown}")
        return f"<{type(self).__name__} {' '.join(parts)}>"

    def text_of(value):
        return repr(value)
    kind.__repr__ = kind.__str__ = text


_pb = ctrader_pb2
_hide(_pb.AuthenticationRequest, "access_token", "refresh_token", "email", "password")
_hide(_pb.AuthenticationReply, "grant_id")
_hide(_pb.ConnectRequest, "grant_id")
for _kind in (_pb.ConnectionData, _pb.ReconnectData, _pb.ConnectionReply, _pb.ReconnectReply):
    _hide(_kind, "id")

__all__ = [
    "CTraderAccount", "CTraderService", "CTraderSugar", "BidAsk", "TradeResult", "CloseResult", "ALL", "TradeCommand", "EventStream",
    "CTraderSignIn",
    "ApiException", "TradeOutcomeUnknown", "dec", "to_decimal",
    "ctrader_pb2", "ctrader_pb2_grpc",
]
