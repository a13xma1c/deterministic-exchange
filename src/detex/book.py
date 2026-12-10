"""Price-time priority limit order book for one instrument.

Each price level is a ``dict[order_id, Order]``. Python dicts keep insertion
order, and order ids are assigned monotonically, so iterating a level yields
time priority and removal is O(1). Prices are kept in a sorted list so best
price lookup is O(1) and insertion of a new level is O(log n).

Nothing here iterates a set or hashes a string, so iteration order is the same
in every process: that is a precondition for replay-determinism.
"""

from __future__ import annotations

from bisect import bisect_left, insort
from typing import Iterator, Optional

from .types import BUY, SELL, Order


class Book:
    def __init__(self, name: str) -> None:
        self.name = name
        self._levels: dict[str, dict[int, dict[int, Order]]] = {BUY: {}, SELL: {}}
        self._prices: dict[str, list[int]] = {BUY: [], SELL: []}  # ascending

    def add(self, o: Order) -> None:
        levels = self._levels[o.side]
        level = levels.get(o.price)
        if level is None:
            level = levels[o.price] = {}
            insort(self._prices[o.side], o.price)
        level[o.order_id] = o

    def remove(self, o: Order) -> bool:
        """Remove ``o`` if resting. Returns False (not an error) if absent."""
        levels = self._levels[o.side]
        level = levels.get(o.price)
        if level is None or o.order_id not in level:
            return False
        del level[o.order_id]
        if not level:
            del levels[o.price]
            prices = self._prices[o.side]
            del prices[bisect_left(prices, o.price)]
        return True

    def best(self, side: str) -> Optional[Order]:
        """Highest-priority resting order on ``side``."""
        prices = self._prices[side]
        if not prices:
            return None
        price = prices[-1] if side == BUY else prices[0]
        return next(iter(self._levels[side][price].values()))

    def level_qty(self, side: str, price: int) -> int:
        return sum(o.leaves for o in self._levels[side].get(price, {}).values())

    def iter_priority(self, side: str) -> Iterator[Order]:
        """Orders best-first. Callers that mutate the book must snapshot."""
        prices = reversed(self._prices[side]) if side == BUY else self._prices[side]
        for p in prices:
            yield from self._levels[side][p].values()

    def __len__(self) -> int:
        return sum(len(lv) for side in self._levels.values() for lv in side.values())
