"""Rule-based trader bots.

Bots are pure rule followers. They hold no clock: the market tells them the
virtual time, and every random draw (jitter, noise orders) comes from their
own :class:`~detex.rng.Rng` stream. Each bot has its own network latency, and
that latency is the *only* thing that distinguishes a sniper from a market
maker in these experiments.

Roles
-----
``MarketMaker``  quotes both sides around its belief of fair value and
                 re-quotes on news and on a timer.
``Sniper``       watches the same public news with much lower latency and
                 takes any quote that the news has made stale.
``Noise``        uninformed taker flow; the revenue the market maker earns.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional, Protocol

from .rng import Rng
from .types import BUY, IOC, LIMIT, OP_CANCEL, OP_NEW, SELL


@dataclass(frozen=True)
class Latency:
    """One-way delays in virtual nanoseconds. ``*_jitter`` is the inclusive
    upper bound of a uniform extra delay drawn per message."""

    md_ns: int  # exchange/news source -> bot
    md_jitter: int
    order_ns: int  # bot -> exchange gateway
    order_jitter: int
    think_ns: int = 0  # bot compute time


@dataclass(frozen=True)
class Action:
    op: str  # OP_NEW or OP_CANCEL
    client_id: int
    side: str = ""
    price: int = 0
    qty: int = 0
    tif: str = LIMIT


class View(Protocol):
    def best_bid(self) -> Optional[tuple[int, int]]: ...
    def best_ask(self) -> Optional[tuple[int, int]]: ...


class Bot:
    role = "bot"

    def __init__(self, name: str, rng: Rng, latency: Latency) -> None:
        self.name = name
        self.rng = rng
        self.latency = latency
        self._cid = 0

    def next_cid(self) -> int:
        self._cid += 1
        return self._cid

    def md_delay(self) -> int:
        lat = self.latency
        return lat.md_ns + self.rng.below(lat.md_jitter + 1) + lat.think_ns

    def order_delay(self) -> int:
        lat = self.latency
        return lat.order_ns + self.rng.below(lat.order_jitter + 1)

    def on_news(self, now: int, fv: int, view: View) -> list[Action]:
        return []

    def timer_delay(self) -> Optional[int]:
        """Delay until the next timer wake-up, or None for no timer."""
        return None

    def start_delay(self) -> Optional[int]:
        """Delay before the first timer wake-up."""
        return self.timer_delay()

    def on_timer(self, now: int, view: View) -> list[Action]:
        return []


class MarketMaker(Bot):
    role = "mm"

    def __init__(self, name: str, rng: Rng, latency: Latency, fv0: int,
                 half_spread: int = 2, size: int = 10, refresh_ns: int = 500_000) -> None:
        super().__init__(name, rng, latency)
        self.fv = fv0
        self.half = half_spread
        self.size = size
        self.refresh_ns = refresh_ns
        self._live: list[int] = []

    def _requote(self) -> list[Action]:
        acts = [Action(OP_CANCEL, cid) for cid in self._live]
        bid, ask = self.next_cid(), self.next_cid()
        self._live = [bid, ask]
        acts.append(Action(OP_NEW, bid, BUY, self.fv - self.half, self.size, LIMIT))
        acts.append(Action(OP_NEW, ask, SELL, self.fv + self.half, self.size, LIMIT))
        return acts

    def on_news(self, now: int, fv: int, view: View) -> list[Action]:
        self.fv = fv
        return self._requote()

    def timer_delay(self) -> Optional[int]:
        return self.refresh_ns

    def start_delay(self) -> Optional[int]:
        return self.rng.between(1, 1000)  # quote almost immediately

    def on_timer(self, now: int, view: View) -> list[Action]:
        return self._requote()


class Sniper(Bot):
    role = "sniper"

    def __init__(self, name: str, rng: Rng, latency: Latency,
                 min_edge: int = 1, size: int = 10) -> None:
        super().__init__(name, rng, latency)
        self.min_edge = min_edge
        self.size = size

    def on_news(self, now: int, fv: int, view: View) -> list[Action]:
        acts = []
        ask, bid = view.best_ask(), view.best_bid()
        if ask is not None and ask[0] <= fv - self.min_edge:
            acts.append(Action(OP_NEW, self.next_cid(), BUY, fv - self.min_edge, self.size, IOC))
        if bid is not None and bid[0] >= fv + self.min_edge:
            acts.append(Action(OP_NEW, self.next_cid(), SELL, fv + self.min_edge, self.size, IOC))
        return acts


class Noise(Bot):
    role = "noise"

    def __init__(self, name: str, rng: Rng, latency: Latency,
                 mean_gap_ns: int = 400_000, max_qty: int = 3) -> None:
        super().__init__(name, rng, latency)
        self.mean_gap = mean_gap_ns
        self.max_qty = max_qty

    def timer_delay(self) -> Optional[int]:
        return self.rng.between(self.mean_gap // 2, self.mean_gap * 3 // 2)

    def on_timer(self, now: int, view: View) -> list[Action]:
        buy = self.rng.below(2) == 0
        qty = self.rng.between(1, self.max_qty)
        quote = view.best_ask() if buy else view.best_bid()
        if quote is None:
            return []
        return [Action(OP_NEW, self.next_cid(), BUY if buy else SELL, quote[0], qty, IOC)]
