"""The matching engine: a deterministic state machine over a command log.

Durability model (command sourcing)
-----------------------------------
``submit(cmd)`` appends the command to the WAL and fsyncs *before* touching any
in-memory state. The WAL therefore holds exactly the inputs, and the engine is
a pure function of them: the same commands in the same order produce the same
books, the same ids and the same events, byte for byte. Recovery is nothing
more than constructing an engine over a non-empty WAL, which replays it.

Consequences that the rest of the design relies on:

* A crash before the WAL record is durable loses the command. The client does
  not know that, so it resubmits; ``cmd_id`` makes that idempotent.
* A crash after the record is durable but before/while applying it loses only
  memory. Replay re-applies the whole command, so a multi-leg execution is
  either entirely absent (record not durable) or entirely present (record
  durable); a half-applied state can never be reconstructed.
* A resubmitted command that is already in the log is not applied again; the
  engine returns the events recorded for it the first time.

The apply path never reads a clock, never draws randomness, and never iterates
a set of strings. Time is the ``ts`` carried on the command.

Implied matching
----------------
A spread instrument ``S = near - far`` trades like any other instrument, but
a spread BUY also executes as "buy near, sell far" against the outright books
and a spread SELL as "sell near, buy far". Each execution slice is *planned*
without mutating anything (:meth:`Engine._implied_plan`) and then committed as
one unit: both leg fills, the spread-level print and all quantity reductions
share one ``exec_id`` and happen inside one WAL command.

Only implied-in is supported (spread orders trade against outright books).
Resting spread orders are re-examined (:meth:`Engine._sweep`) whenever new
outright liquidity rests, so a spread never sits crossed against the legs.
Batch auctions support outright instruments only.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from typing import Optional

from .book import Book
from .faults import FaultInjector
from .types import (
    BUY,
    IMPLIED,
    IOC,
    LIMIT,
    OP_AUCTION,
    OP_CANCEL,
    OP_NEW,
    OP_NEW_BATCH,
    SELL,
    Accepted,
    AuctionResult,
    Cancelled,
    Command,
    Event,
    Fill,
    Order,
    Rejected,
    canonical,
    opposite,
)
from .wal import WAL


@dataclass(frozen=True)
class SpreadDef:
    """Calendar spread priced as ``near - far``. Buying it buys near, sells far."""

    name: str
    near: str
    far: str


@dataclass(frozen=True)
class ExchangeConfig:
    instruments: tuple[str, ...]
    spreads: tuple[SpreadDef, ...] = ()

    def to_dict(self) -> dict:
        return {
            "instruments": list(self.instruments),
            "spreads": [[s.name, s.near, s.far] for s in self.spreads],
        }

    @staticmethod
    def from_dict(d: dict) -> "ExchangeConfig":
        return ExchangeConfig(
            tuple(d["instruments"]), tuple(SpreadDef(*s) for s in d["spreads"])
        )


@dataclass(frozen=True)
class _Plan:
    near: Order  # passive order consumed on the near leg
    far: Order  # passive order consumed on the far leg
    qty: int
    price: int  # implied spread price = near price - far price


class Engine:
    def __init__(
        self,
        config: ExchangeConfig,
        wal: Optional[WAL] = None,
        fault: Optional[FaultInjector] = None,
    ) -> None:
        names = list(config.instruments) + [s.name for s in config.spreads]
        if len(set(names)) != len(names):
            raise ValueError("instrument and spread names must be unique")
        for s in config.spreads:
            if s.near not in config.instruments or s.far not in config.instruments:
                raise ValueError(f"spread {s.name} references an unknown leg")
            if s.near == s.far:
                raise ValueError(f"spread {s.name} has identical legs")
        self.config = config
        self.wal = wal
        self.fault = fault
        self.books: dict[str, Book] = {n: Book(n) for n in names}
        self._spread = {s.name: s for s in config.spreads}
        self._legs = {leg for s in config.spreads for leg in (s.near, s.far)}
        self._orders: dict[int, Order] = {}
        self._by_client: dict[tuple[str, int], int] = {}
        self._next_order_id = 1
        self._next_exec_id = 1
        self._last_price: dict[str, int] = {}
        self.events: list[Event] = []
        self._cmd_span: dict[int, tuple[int, int]] = {}
        self.replayed = 0
        if wal is not None:
            self._start_from_wal(wal)

    # ------------------------------------------------------------------
    # durability
    # ------------------------------------------------------------------

    def _fp(self, name: str) -> None:
        if self.fault is not None:
            self.fault.point(name)

    def _start_from_wal(self, wal: WAL) -> None:
        recs = wal.records()
        if not recs:
            wal.append("config", self.config.to_dict())
            return
        if recs[0].kind != "config":
            raise ValueError("WAL does not start with a config record")
        if ExchangeConfig.from_dict(recs[0].payload) != self.config:
            raise ValueError("WAL was written under a different configuration")
        for rec in recs[1:]:
            if rec.kind != "cmd":
                raise ValueError(f"unexpected WAL record kind {rec.kind!r}")
            self._apply(Command.from_dict(rec.payload))
            self.replayed += 1

    def submit(self, cmd: Command) -> list[Event]:
        """Durably log then apply ``cmd``. Idempotent on ``cmd.cmd_id``."""
        span = self._cmd_span.get(cmd.cmd_id)
        if span is not None:
            return self.events[span[0] : span[1]]
        if self.wal is not None:
            self.wal.append("cmd", cmd.to_dict())
        self._fp("engine.after_wal")
        out = self._apply(cmd)
        self._fp("engine.after_apply")
        return out

    # ------------------------------------------------------------------
    # state inspection
    # ------------------------------------------------------------------

    def top_of_book(
        self, instrument: str
    ) -> tuple[Optional[tuple[int, int]], Optional[tuple[int, int]]]:
        """((bid_price, bid_qty), (ask_price, ask_qty)); a side is None if empty."""
        book = self.books[instrument]
        out = []
        for side in (BUY, SELL):
            o = book.best(side)
            out.append(None if o is None else (o.price, book.level_qty(side, o.price)))
        return out[0], out[1]

    def snapshot(self) -> dict:
        books = {}
        for name in sorted(self.books):
            b = self.books[name]
            books[name] = {
                side: [
                    [o.order_id, o.trader, o.client_id, o.price, o.leaves, o.tif]
                    for o in b.iter_priority(side)
                ]
                for side in (BUY, SELL)
            }
        return {
            "next_order_id": self._next_order_id,
            "next_exec_id": self._next_exec_id,
            "last_price": sorted(self._last_price.items()),
            "commands": len(self._cmd_span),
            "books": books,
        }

    def state_hash(self) -> str:
        return hashlib.sha256(canonical(self.snapshot()).encode()).hexdigest()

    def events_hash(self) -> str:
        blob = canonical([e.to_dict() for e in self.events])
        return hashlib.sha256(blob.encode()).hexdigest()

    # ------------------------------------------------------------------
    # command dispatch
    # ------------------------------------------------------------------

    def _apply(self, cmd: Command) -> list[Event]:
        start = len(self.events)
        if cmd.op == OP_NEW:
            self._new(cmd, batch=False)
        elif cmd.op == OP_NEW_BATCH:
            self._new(cmd, batch=True)
        elif cmd.op == OP_CANCEL:
            self._cancel(cmd)
        elif cmd.op == OP_AUCTION:
            self._auction(cmd)
        else:
            self._reject(cmd, "BAD_OP")
        end = len(self.events)
        self._cmd_span[cmd.cmd_id] = (start, end)
        return self.events[start:end]

    def _reject(self, cmd: Command, reason: str) -> None:
        self.events.append(
            Rejected(cmd.cmd_id, cmd.trader, cmd.client_id, reason, cmd.ts)
        )

    def _validate_new(self, cmd: Command, batch: bool) -> Optional[str]:
        if cmd.instrument not in self.books:
            return "UNKNOWN_INSTRUMENT"
        if cmd.side not in (BUY, SELL):
            return "BAD_SIDE"
        if cmd.tif not in (LIMIT, IOC):
            return "BAD_TIF"
        if cmd.qty <= 0:
            return "BAD_QTY"
        if cmd.instrument not in self._spread and cmd.price <= 0:
            return "BAD_PRICE"
        if not cmd.trader or cmd.trader == IMPLIED:
            return "BAD_TRADER"
        if batch and cmd.instrument in self._spread:
            return "SPREAD_NOT_SUPPORTED_IN_BATCH"
        if (cmd.trader, cmd.client_id) in self._by_client:
            return "DUPLICATE_CLIENT_ID"
        return None

    # ------------------------------------------------------------------
    # new orders
    # ------------------------------------------------------------------

    def _new(self, cmd: Command, batch: bool) -> None:
        reason = self._validate_new(cmd, batch)
        if reason is not None:
            self._reject(cmd, reason)
            return
        order = Order(
            order_id=self._next_order_id,
            trader=cmd.trader,
            client_id=cmd.client_id,
            instrument=cmd.instrument,
            side=cmd.side,
            price=cmd.price,
            qty=cmd.qty,
            leaves=cmd.qty,
            tif=cmd.tif,
            ts=cmd.ts,
        )
        self._next_order_id += 1
        self._orders[order.order_id] = order
        self._by_client[(order.trader, order.client_id)] = order.order_id
        self.events.append(
            Accepted(
                order.order_id,
                order.trader,
                order.client_id,
                order.instrument,
                order.side,
                order.price,
                order.qty,
                cmd.ts,
            )
        )
        if batch:
            self.books[order.instrument].add(order)  # no matching until the auction
            return
        if order.instrument in self._spread:
            self._match_spread(order, cmd.ts)
        else:
            self._match_outright(order, cmd.ts)
        if order.leaves == 0:
            return
        if order.tif == IOC:
            self._cancel_order(order, "IOC_REMAINDER", cmd.ts)
            return
        self.books[order.instrument].add(order)
        if order.instrument in self._legs:
            self._sweep(order.order_id, cmd.ts)

    # ------------------------------------------------------------------
    # outright matching
    # ------------------------------------------------------------------

    @staticmethod
    def _crosses(side: str, limit: int, passive_price: int) -> bool:
        return passive_price <= limit if side == BUY else passive_price >= limit

    def _match_outright(self, order: Order, ts: int) -> None:
        book = self.books[order.instrument]
        opp = opposite(order.side)
        while order.leaves > 0:
            top = book.best(opp)
            if top is None or not self._crosses(order.side, order.price, top.price):
                break
            qty = min(order.leaves, top.leaves)
            buy_o, sell_o = (order, top) if order.side == BUY else (top, order)
            self._fill(ts, order.instrument, top.price, qty, buy_o, sell_o,
                       order.order_id, self._new_exec_id())
            self._consume(top, qty)
            self._consume(order, qty)

    # ------------------------------------------------------------------
    # spread / implied matching
    # ------------------------------------------------------------------

    def _implied_plan(self, order: Order) -> Optional[_Plan]:
        """Pure: what one implied execution slice for ``order`` would be."""
        sp = self._spread[order.instrument]
        near_book, far_book = self.books[sp.near], self.books[sp.far]
        if order.side == BUY:  # buy near at its ask, sell far at its bid
            n, f = near_book.best(SELL), far_book.best(BUY)
        else:  # sell near at its bid, buy far at its ask
            n, f = near_book.best(BUY), far_book.best(SELL)
        if n is None or f is None:
            return None
        px = n.price - f.price
        if order.side == BUY and px > order.price:
            return None
        if order.side == SELL and px < order.price:
            return None
        return _Plan(n, f, min(order.leaves, n.leaves, f.leaves), px)

    def _exec_implied(self, order: Order, plan: _Plan, aggressor_id: int, ts: int) -> None:
        """Commit one slice: both legs and the spread print, one exec_id."""
        sp = self._spread[order.instrument]
        exec_id = self._new_exec_id()
        q = plan.qty
        if order.side == BUY:
            near, far = (order, plan.near), (plan.far, order)
            spread_buy, spread_sell = order, None
        else:
            near, far = (plan.near, order), (order, plan.far)
            spread_buy, spread_sell = None, order
        self._fill(ts, sp.near, plan.near.price, q, near[0], near[1], aggressor_id, exec_id)
        self._consume(plan.near, q)
        self._fp("engine.mid_exec")  # crash here: near leg applied, far leg not
        self._fill(ts, sp.far, plan.far.price, q, far[0], far[1], aggressor_id, exec_id)
        self._consume(plan.far, q)
        self._fill(ts, sp.name, plan.price, q, spread_buy, spread_sell, aggressor_id, exec_id)
        self._consume(order, q)

    def _match_spread(self, order: Order, ts: int) -> None:
        book = self.books[order.instrument]
        opp = opposite(order.side)
        while order.leaves > 0:
            direct = book.best(opp)
            if direct is not None and not self._crosses(order.side, order.price, direct.price):
                direct = None
            plan = self._implied_plan(order)
            if direct is None and plan is None:
                break
            direct_better = direct is not None and (
                plan is None
                or (direct.price <= plan.price if order.side == BUY else direct.price >= plan.price)
            )
            if direct_better:
                qty = min(order.leaves, direct.leaves)
                buy_o, sell_o = (order, direct) if order.side == BUY else (direct, order)
                self._fill(ts, order.instrument, direct.price, qty, buy_o, sell_o,
                           order.order_id, self._new_exec_id())
                self._consume(direct, qty)
                self._consume(order, qty)
            else:
                self._exec_implied(order, plan, order.order_id, ts)

    def _sweep(self, trigger_id: int, ts: int) -> None:
        """Let resting spread orders trade against newly rested outright liquidity.

        Executions only consume liquidity, so one pass in priority order is
        enough: an order that cannot trade now cannot trade later in the pass.
        """
        for sp in self.config.spreads:
            book = self.books[sp.name]
            for side in (BUY, SELL):
                for order in list(book.iter_priority(side)):
                    while order.leaves > 0:
                        plan = self._implied_plan(order)
                        if plan is None:
                            break
                        self._exec_implied(order, plan, trigger_id, ts)

    # ------------------------------------------------------------------
    # cancels
    # ------------------------------------------------------------------

    def _cancel(self, cmd: Command) -> None:
        oid = self._by_client.get((cmd.trader, cmd.client_id))
        if oid is None:
            self._reject(cmd, "UNKNOWN_ORDER")
            return
        self._cancel_order(self._orders[oid], "USER", cmd.ts)

    def _cancel_order(self, order: Order, reason: str, ts: int) -> None:
        self.books[order.instrument].remove(order)
        self._retire(order)
        self.events.append(
            Cancelled(order.order_id, order.trader, order.client_id,
                      order.instrument, order.leaves, reason, ts)
        )

    # ------------------------------------------------------------------
    # batch auction
    # ------------------------------------------------------------------

    def _auction(self, cmd: Command) -> None:
        instr = cmd.instrument
        if instr not in self.books or instr in self._spread:
            self._reject(cmd, "BAD_AUCTION_INSTRUMENT")
            return
        book = self.books[instr]
        bids = list(book.iter_priority(BUY))
        asks = list(book.iter_priority(SELL))
        bid_qty: dict[int, int] = {}
        ask_qty: dict[int, int] = {}
        for o in bids:
            bid_qty[o.price] = bid_qty.get(o.price, 0) + o.leaves
        for o in asks:
            ask_qty[o.price] = ask_qty.get(o.price, 0) + o.leaves
        prices = sorted(set(bid_qty) | set(ask_qty))  # ints only: order is defined
        supply: dict[int, int] = {}
        run = 0
        for p in prices:
            run += ask_qty.get(p, 0)
            supply[p] = run
        demand: dict[int, int] = {}
        run = 0
        for p in reversed(prices):
            run += bid_qty.get(p, 0)
            demand[p] = run
        ref = self._last_price.get(instr)
        best_key = None
        best_price = 0
        for p in prices:
            vol = min(supply[p], demand[p])
            # max volume, then min imbalance, then closest to last price,
            # then lowest price: a total order, so the result is unique.
            key = (-vol, abs(demand[p] - supply[p]), 0 if ref is None else abs(p - ref), p)
            if best_key is None or key < best_key:
                best_key, best_price = key, p
        volume = 0 if best_key is None else -best_key[0]
        if volume > 0:
            buys = [o for o in bids if o.price >= best_price]
            sells = [o for o in asks if o.price <= best_price]
            remaining, i, j = volume, 0, 0
            while remaining > 0:
                b, s = buys[i], sells[j]
                qty = min(remaining, b.leaves, s.leaves)
                self._fill(cmd.ts, instr, best_price, qty, b, s, 0, self._new_exec_id())
                self._consume(b, qty)
                self._consume(s, qty)
                remaining -= qty
                if b.leaves == 0:
                    i += 1
                if s.leaves == 0:
                    j += 1
        else:
            best_price = 0
        for side in (BUY, SELL):
            for o in list(book.iter_priority(side)):
                if o.tif == IOC:
                    self._cancel_order(o, "IOC_REMAINDER", cmd.ts)
        self.events.append(AuctionResult(instr, best_price, volume, cmd.ts))

    # ------------------------------------------------------------------
    # helpers
    # ------------------------------------------------------------------

    def _new_exec_id(self) -> int:
        eid = self._next_exec_id
        self._next_exec_id += 1
        return eid

    def _fill(self, ts: int, instr: str, price: int, qty: int,
              buy_o: Optional[Order], sell_o: Optional[Order],
              aggressor_id: int, exec_id: int) -> None:
        if instr not in self._spread:
            self._last_price[instr] = price
        self.events.append(
            Fill(
                ts=ts,
                instrument=instr,
                price=price,
                qty=qty,
                buyer=buy_o.trader if buy_o else IMPLIED,
                seller=sell_o.trader if sell_o else IMPLIED,
                buy_order_id=buy_o.order_id if buy_o else 0,
                sell_order_id=sell_o.order_id if sell_o else 0,
                aggressor_order_id=aggressor_id,
                exec_id=exec_id,
            )
        )

    def _consume(self, order: Order, qty: int) -> None:
        order.leaves -= qty
        if order.leaves == 0:
            self.books[order.instrument].remove(order)
            self._retire(order)

    def _retire(self, order: Order) -> None:
        self._orders.pop(order.order_id, None)
        self._by_client.pop((order.trader, order.client_id), None)
