"""Shared helpers for the test-suite."""

from __future__ import annotations

from detex.engine import Engine, ExchangeConfig, SpreadDef
from detex.faults import FaultInjector, SimulatedCrash
from detex.types import BUY, LIMIT, OP_CANCEL, OP_NEW, Command
from detex.wal import WAL, MemStore

CFG = ExchangeConfig(("F1", "F2"), (SpreadDef("CAL", "F1", "F2"),))
PLAIN = ExchangeConfig(("X",))


class Ids:
    def __init__(self) -> None:
        self.n = 0

    def __call__(self) -> int:
        self.n += 1
        return self.n


def new(cid, ts, trader, client_id, instrument, side, price, qty, tif=LIMIT, op=OP_NEW):
    return Command(cid, ts, op, trader, client_id, instrument, side, price, qty, tif)


def cancel(cid, ts, trader, client_id, instrument="X"):
    return Command(cid, ts, OP_CANCEL, trader, client_id, instrument)


def fills(events):
    return [e for e in events if type(e).__name__ == "Fill"]


def crash_replay(config, cmds, crash_hit, lose_unsynced):
    """Run ``cmds`` through an engine that dies at fault-point ``crash_hit``,
    restart it from the durable bytes, and resubmit like a client would."""
    store = MemStore()
    fault = FaultInjector({crash_hit}, lose_unsynced=lose_unsynced)

    def boot():
        while True:
            try:
                return Engine(config, WAL(store, fault), fault)
            except SimulatedCrash:  # crash while writing the config record
                if lose_unsynced:
                    store.drop_unsynced()

    engine = boot()
    for cmd in cmds:
        while True:
            try:
                engine.submit(cmd)
                break
            except SimulatedCrash:
                if lose_unsynced:
                    store.drop_unsynced()
                engine = boot()
    return engine, fault
