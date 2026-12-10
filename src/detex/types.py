"""Core value types: commands going into the engine and events coming out.

Everything is an integer (ticks, lots, virtual nanoseconds) so no floating
point can leak into the matching path, and everything serialises to canonical
JSON so it can be hashed and written to the write-ahead log byte-for-byte.
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from typing import Any, ClassVar

BUY = "B"
SELL = "S"

LIMIT = "LIMIT"  # rests if not fully matched
IOC = "IOC"  # immediate-or-cancel: remainder is cancelled

OP_NEW = "NEW"  # continuous matching
OP_NEW_BATCH = "NEW_BATCH"  # queue for the next auction, no matching
OP_CANCEL = "CANCEL"
OP_AUCTION = "AUCTION"  # uncross one instrument at a single clearing price

IMPLIED = "IMPLIED"  # counterparty name for the synthetic side of a spread fill


def opposite(side: str) -> str:
    return SELL if side == BUY else BUY


def canonical(obj: Any) -> str:
    """Canonical JSON: the single serialisation used for the WAL and hashes."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"))


# --------------------------------------------------------------------------
# Commands
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class Command:
    """One input to the engine. This is exactly what the WAL stores.

    ``cmd_id`` is assigned by the caller and makes submission idempotent: a
    client that does not know whether its command survived a crash simply
    resubmits it. ``ts`` is virtual time in nanoseconds.
    """

    cmd_id: int
    ts: int
    op: str
    trader: str = ""
    client_id: int = 0
    instrument: str = ""
    side: str = ""
    price: int = 0
    qty: int = 0
    tif: str = LIMIT

    def to_dict(self) -> dict:
        return asdict(self)

    @staticmethod
    def from_dict(d: dict) -> "Command":
        return Command(**d)


# --------------------------------------------------------------------------
# Orders (engine-internal, mutable)
# --------------------------------------------------------------------------


@dataclass
class Order:
    order_id: int  # monotonic: doubles as time priority
    trader: str
    client_id: int
    instrument: str
    side: str
    price: int
    qty: int
    leaves: int
    tif: str
    ts: int


# --------------------------------------------------------------------------
# Events (engine output, immutable)
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class Accepted:
    TAG: ClassVar[str] = "accepted"
    order_id: int
    trader: str
    client_id: int
    instrument: str
    side: str
    price: int
    qty: int
    ts: int

    def to_dict(self) -> dict:
        return {"t": self.TAG, **asdict(self)}


@dataclass(frozen=True)
class Fill:
    """A trade. ``exec_id`` groups every fill belonging to one atomic
    execution: the legs and the spread-level print of an implied trade share
    one ``exec_id``. A fill against the synthetic side has order id 0."""

    TAG: ClassVar[str] = "fill"
    ts: int
    instrument: str
    price: int
    qty: int
    buyer: str
    seller: str
    buy_order_id: int
    sell_order_id: int
    aggressor_order_id: int
    exec_id: int

    def to_dict(self) -> dict:
        return {"t": self.TAG, **asdict(self)}


@dataclass(frozen=True)
class Cancelled:
    TAG: ClassVar[str] = "cancelled"
    order_id: int
    trader: str
    client_id: int
    instrument: str
    leaves: int
    reason: str  # "USER" | "IOC_REMAINDER"
    ts: int

    def to_dict(self) -> dict:
        return {"t": self.TAG, **asdict(self)}


@dataclass(frozen=True)
class Rejected:
    TAG: ClassVar[str] = "rejected"
    cmd_id: int
    trader: str
    client_id: int
    reason: str
    ts: int

    def to_dict(self) -> dict:
        return {"t": self.TAG, **asdict(self)}


@dataclass(frozen=True)
class AuctionResult:
    TAG: ClassVar[str] = "auction"
    instrument: str
    price: int  # 0 when nothing traded
    volume: int
    ts: int

    def to_dict(self) -> dict:
        return {"t": self.TAG, **asdict(self)}


Event = Accepted | Fill | Cancelled | Rejected | AuctionResult
