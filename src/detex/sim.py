"""Deterministic market simulation in virtual nanoseconds.

One event loop, one total order
-------------------------------
Every happening is an event ``(time_ns, rank, seq, kind, payload)`` in a heap.
``seq`` is a global counter assigned when the event is scheduled, so no two
events ever compare equal and the processing order is a pure function of the
seed and config. At equal time the ranks apply: news, then bot wake-ups, then
messages reaching the gateway, then the batch auction. A message that arrives
exactly on an auction boundary is therefore included in that batch.

Three market structures, same bots, same news, same seed
--------------------------------------------------------
``continuous``  every message reaches the engine the instant it arrives.
``batch``       frequent batch auction: orders queue (no matching) and the
                book is uncrossed at a single price every ``batch_interval_ns``.
                Cancels act on arrival, so a maker that gets its cancel in
                before the boundary is protected.
``bump``        speed bump on *aggressive* (IOC) orders only: they are held
                ``bump_ns`` before reaching the engine; passive orders and
                cancels are not delayed.

Value extraction metric
-----------------------
Each fill is marked to the true fair value at the moment of the fill: a buyer
gains ``(fv - price) * qty``, a seller ``(price - fv) * qty``. That is
zero-sum across participants, so the sniper's total is exactly what it takes
from everyone else.

Crashes
-------
The exchange can crash and restart; the clients (bots) do not. When a submit
raises ``SimulatedCrash`` the market rebuilds the engine from the durable WAL
and resubmits the same command (same ``cmd_id``). Restart takes zero virtual
time, so a recovered run must be indistinguishable from an uncrashed one.
"""

from __future__ import annotations

import heapq
from dataclasses import dataclass
from typing import Optional

from .bots import Action, Bot, Latency, MarketMaker, Noise, Sniper
from .engine import Engine, ExchangeConfig
from .faults import FaultInjector, SimulatedCrash
from .rng import Rng
from .types import IOC, OP_AUCTION, OP_CANCEL, OP_NEW, OP_NEW_BATCH, Command, Fill
from .wal import WAL, MemStore

CONTINUOUS = "continuous"
BATCH = "batch"
BUMP = "bump"
MODES = (CONTINUOUS, BATCH, BUMP)

# event ranks (lower runs first at equal time)
_R_NEWS, _R_BOT, _R_GATEWAY, _R_AUCTION = 0, 1, 2, 3
# event kinds
_NEWS, _BOT_NEWS, _BOT_TIMER, _ARRIVE, _RELEASE, _AUCTION = range(6)

INSTRUMENT = "XYZ"


@dataclass(frozen=True)
class MarketConfig:
    mode: str = CONTINUOUS
    seed: int = 1
    duration_ns: int = 100_000_000
    batch_interval_ns: int = 1_000_000
    bump_ns: int = 350_000
    fv0: int = 10_000
    news_gap_ns: int = 3_000_000
    jump_max: int = 5
    n_makers: int = 2
    n_snipers: int = 1
    n_noise: int = 3
    maker_latency: Latency = Latency(60_000, 20_000, 60_000, 20_000)
    sniper_latency: Latency = Latency(5_000, 2_000, 5_000, 2_000)
    noise_latency: Latency = Latency(0, 0, 100_000, 50_000)


@dataclass(frozen=True)
class Result:
    mode: str
    seed: int
    pnl: dict  # role -> value extracted (+) / lost (-), in ticks*lots
    volume: dict  # role -> lots traded
    fills: int
    news: int
    commands: int
    crashes: int
    events_hash: str
    state_hash: str

    @property
    def sniper_pnl(self) -> int:
        return self.pnl.get("sniper", 0)

    def fingerprint(self) -> tuple:
        """Everything that must be identical between a crashed-and-recovered
        run and an uncrashed one (``crashes`` is deliberately excluded)."""
        return (
            self.events_hash,
            self.state_hash,
            tuple(sorted(self.pnl.items())),
            tuple(sorted(self.volume.items())),
            self.fills,
            self.news,
            self.commands,
        )


class _View:
    def __init__(self, market: "Market") -> None:
        self._m = market

    def best_bid(self) -> Optional[tuple[int, int]]:
        return self._m.engine.top_of_book(INSTRUMENT)[0]

    def best_ask(self) -> Optional[tuple[int, int]]:
        return self._m.engine.top_of_book(INSTRUMENT)[1]


class Market:
    def __init__(
        self,
        cfg: MarketConfig,
        store: Optional[MemStore] = None,
        fault: Optional[FaultInjector] = None,
    ) -> None:
        if cfg.mode not in MODES:
            raise ValueError(f"unknown mode {cfg.mode!r}")
        if fault is not None and store is None:
            raise ValueError("fault injection needs a store to recover from")
        self.cfg = cfg
        self.store = store
        self.fault = fault
        self._xcfg = ExchangeConfig((INSTRUMENT,))
        self.crashes = 0
        self.engine = self._boot()

        root = Rng(cfg.seed)
        self.bots: list[Bot] = []
        for i in range(cfg.n_makers):
            n = f"mm{i}"
            self.bots.append(MarketMaker(n, root.child(n), cfg.maker_latency, cfg.fv0))
        for i in range(cfg.n_snipers):
            n = f"sn{i}"
            self.bots.append(Sniper(n, root.child(n), cfg.sniper_latency))
        for i in range(cfg.n_noise):
            n = f"nz{i}"
            self.bots.append(Noise(n, root.child(n), cfg.noise_latency))
        self._role = {b.name: b.role for b in self.bots}
        self._news_rng = root.child("news")

        self.now = 0
        self.fv = cfg.fv0
        self._heap: list[tuple] = []
        self._seq = 0
        self._cmd_id = 0
        self._news_seq = 0
        self._last_news: dict[str, int] = {}
        self._view = _View(self)
        self._pnl: dict[str, int] = {}
        self._volume: dict[str, int] = {}
        self._fills = 0

    # ------------------------------------------------------------------
    # engine lifecycle and crash recovery
    # ------------------------------------------------------------------

    def _boot(self) -> Engine:
        while True:
            try:
                wal = WAL(self.store, self.fault) if self.store is not None else None
                return Engine(self._xcfg, wal, self.fault)
            except SimulatedCrash:
                self._after_crash()

    def _after_crash(self) -> None:
        self.crashes += 1
        if self.fault is not None and self.fault.lose_unsynced:
            self.store.drop_unsynced()

    def _submit(self, cmd: Command) -> list:
        while True:
            try:
                return self.engine.submit(cmd)
            except SimulatedCrash:
                self._after_crash()
                self.engine = self._boot()
                # loop: resubmit the same cmd_id; the engine dedups if the
                # command turned out to be durable.

    # ------------------------------------------------------------------
    # scheduling
    # ------------------------------------------------------------------

    def _push(self, t: int, rank: int, kind: int, payload: tuple) -> None:
        self._seq += 1
        heapq.heappush(self._heap, (t, rank, self._seq, kind, payload))

    def _schedule_news(self) -> None:
        gap = self.cfg.news_gap_ns
        self._push(self.now + self._news_rng.between(gap // 2, gap * 3 // 2),
                   _R_NEWS, _NEWS, ())

    def _send(self, bot: Bot, acts: list[Action]) -> None:
        for a in acts:
            self._push(self.now + bot.order_delay(), _R_GATEWAY, _ARRIVE, (bot, a))

    # ------------------------------------------------------------------
    # main loop
    # ------------------------------------------------------------------

    def run(self) -> Result:
        cfg = self.cfg
        self._schedule_news()
        for b in self.bots:
            d = b.start_delay()
            if d is not None:
                self._push(d, _R_BOT, _BOT_TIMER, (b,))
        if cfg.mode == BATCH:
            self._push(cfg.batch_interval_ns, _R_AUCTION, _AUCTION, ())

        while self._heap and self._heap[0][0] <= cfg.duration_ns:
            t, _, _, kind, payload = heapq.heappop(self._heap)
            self.now = t
            if kind == _NEWS:
                self._on_news()
            elif kind == _BOT_NEWS:
                self._on_bot_news(*payload)
            elif kind == _BOT_TIMER:
                self._on_bot_timer(*payload)
            elif kind == _ARRIVE:
                self._on_arrive(*payload)
            elif kind == _RELEASE:
                self._to_engine(*payload)
            else:
                self._on_auction()
        return self._result()

    # ------------------------------------------------------------------
    # event handlers
    # ------------------------------------------------------------------

    def _on_news(self) -> None:
        cfg = self.cfg
        mag = self._news_rng.between(1, cfg.jump_max)
        up = self._news_rng.below(2) == 0
        self.fv = max(1000, self.fv + (mag if up else -mag))
        self._news_seq += 1
        for b in self.bots:
            if b.role in ("mm", "sniper"):
                self._push(self.now + b.md_delay(), _R_BOT, _BOT_NEWS,
                           (b, self._news_seq, self.fv))
        self._schedule_news()

    def _on_bot_news(self, bot: Bot, news_seq: int, fv: int) -> None:
        if news_seq <= self._last_news.get(bot.name, 0):
            return  # a later headline already overtook this one in transit
        self._last_news[bot.name] = news_seq
        self._send(bot, bot.on_news(self.now, fv, self._view))

    def _on_bot_timer(self, bot: Bot) -> None:
        self._send(bot, bot.on_timer(self.now, self._view))
        d = bot.timer_delay()
        if d is not None:
            self._push(self.now + d, _R_BOT, _BOT_TIMER, (bot,))

    def _on_arrive(self, bot: Bot, act: Action) -> None:
        if self.cfg.mode == BUMP and act.op == OP_NEW and act.tif == IOC:
            self._push(self.now + self.cfg.bump_ns, _R_GATEWAY, _RELEASE, (bot, act))
        else:
            self._to_engine(bot, act)

    def _to_engine(self, bot: Bot, act: Action) -> None:
        op = act.op
        if op == OP_NEW and self.cfg.mode == BATCH:
            op = OP_NEW_BATCH
        self._cmd_id += 1
        cmd = Command(self._cmd_id, self.now, op, bot.name, act.client_id,
                      INSTRUMENT, act.side, act.price, act.qty, act.tif)
        self._record(self._submit(cmd))

    def _on_auction(self) -> None:
        self._cmd_id += 1
        cmd = Command(self._cmd_id, self.now, OP_AUCTION, instrument=INSTRUMENT)
        self._record(self._submit(cmd))
        self._push(self.now + self.cfg.batch_interval_ns, _R_AUCTION, _AUCTION, ())

    # ------------------------------------------------------------------
    # metrics
    # ------------------------------------------------------------------

    def _record(self, events: list) -> None:
        for e in events:
            if not isinstance(e, Fill):
                continue
            self._fills += 1
            br, sr = self._role[e.buyer], self._role[e.seller]
            gain = (self.fv - e.price) * e.qty
            self._pnl[br] = self._pnl.get(br, 0) + gain
            self._pnl[sr] = self._pnl.get(sr, 0) - gain
            self._volume[br] = self._volume.get(br, 0) + e.qty
            self._volume[sr] = self._volume.get(sr, 0) + e.qty

    def _result(self) -> Result:
        return Result(
            mode=self.cfg.mode,
            seed=self.cfg.seed,
            pnl=dict(sorted(self._pnl.items())),
            volume=dict(sorted(self._volume.items())),
            fills=self._fills,
            news=self._news_seq,
            commands=self._cmd_id,
            crashes=self.crashes,
            events_hash=self.engine.events_hash(),
            state_hash=self.engine.state_hash(),
        )


def run_market(cfg: MarketConfig, store: Optional[MemStore] = None,
               fault: Optional[FaultInjector] = None) -> Result:
    return Market(cfg, store, fault).run()


def run_with_wal(cfg: MarketConfig) -> Result:
    return run_market(cfg, MemStore())


def compare_modes(seeds: range, **overrides) -> dict[str, list[Result]]:
    """Same seeds under every market structure."""
    out: dict[str, list[Result]] = {m: [] for m in MODES}
    for m in MODES:
        for s in seeds:
            out[m].append(run_market(MarketConfig(mode=m, seed=s, **overrides)))
    return out
