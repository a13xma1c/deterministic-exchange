"""Implied (spread) matching: correctness and all-or-nothing atomicity."""

import pytest

from detex.engine import Engine
from detex.faults import FaultInjector
from detex.types import BUY, IMPLIED, IOC, SELL
from detex.wal import WAL, MemStore

from .helpers import CFG, crash_replay, fills, new


def seed_legs(e):
    """F1 offered at 110, F2 bid at 100  =>  implied CAL ask = 10."""
    e.submit(new(1, 1, "mm1", 1, "F1", SELL, 110, 5))
    e.submit(new(2, 2, "mm2", 1, "F2", BUY, 100, 5))


def test_spread_buy_executes_both_legs_and_spread_print_atomically():
    e = Engine(CFG)
    seed_legs(e)
    ev = e.submit(new(3, 3, "tr", 1, "CAL", BUY, 10, 3))
    fs = fills(ev)
    assert {f.instrument for f in fs} == {"F1", "F2", "CAL"}
    assert len({f.exec_id for f in fs}) == 1
    by = {f.instrument: f for f in fs}
    assert (by["F1"].buyer, by["F1"].seller, by["F1"].price) == ("tr", "mm1", 110)
    assert (by["F2"].buyer, by["F2"].seller, by["F2"].price) == ("mm2", "tr", 100)
    assert (by["CAL"].buyer, by["CAL"].seller, by["CAL"].price) == ("tr", IMPLIED, 10)
    assert all(f.qty == 3 for f in fs)
    assert e.top_of_book("F1")[1] == (110, 2)
    assert e.top_of_book("F2")[0] == (100, 2)


def test_spread_sell_mirrors():
    e = Engine(CFG)
    e.submit(new(1, 1, "mm1", 1, "F1", BUY, 105, 4))
    e.submit(new(2, 2, "mm2", 1, "F2", SELL, 100, 4))  # implied CAL bid = 5
    ev = e.submit(new(3, 3, "tr", 1, "CAL", SELL, 5, 4))
    by = {f.instrument: f for f in fills(ev)}
    assert (by["F1"].buyer, by["F1"].seller) == ("mm1", "tr")
    assert (by["F2"].buyer, by["F2"].seller) == ("tr", "mm2")
    assert by["CAL"].seller == "tr" and by["CAL"].price == 5
    assert e.top_of_book("F1") == (None, None) and e.top_of_book("F2") == (None, None)


def test_limit_price_respected_no_partial_leg_when_not_crossing():
    e = Engine(CFG)
    seed_legs(e)
    ev = e.submit(new(3, 3, "tr", 1, "CAL", BUY, 9, 3, tif=IOC))  # needs <= 9, implied is 10
    assert not fills(ev)
    assert e.top_of_book("F1")[1] == (110, 5) and e.top_of_book("F2")[0] == (100, 5)


def test_missing_leg_means_no_trade_at_all():
    e = Engine(CFG)
    e.submit(new(1, 1, "mm1", 1, "F1", SELL, 110, 5))  # no F2 bid
    ev = e.submit(new(2, 2, "tr", 1, "CAL", BUY, 50, 3, tif=IOC))
    assert not fills(ev)
    assert e.top_of_book("F1")[1] == (110, 5)


def test_quantity_limited_by_thinnest_leg_and_consumes_in_slices():
    e = Engine(CFG)
    e.submit(new(1, 1, "a", 1, "F1", SELL, 110, 2))
    e.submit(new(2, 2, "b", 1, "F1", SELL, 111, 5))
    e.submit(new(3, 3, "c", 1, "F2", BUY, 100, 4))
    ev = e.submit(new(4, 4, "tr", 1, "CAL", BUY, 11, 6, tif=IOC))
    cal = [f for f in fills(ev) if f.instrument == "CAL"]
    # slice 1: 2 lots @10 (110-100); slice 2: 2 lots @11 (111-100); F2 exhausted
    assert [(f.qty, f.price) for f in cal] == [(2, 10), (2, 11)]
    for exec_id in {f.exec_id for f in fills(ev)}:
        legs = [f for f in fills(ev) if f.exec_id == exec_id]
        assert len({f.qty for f in legs}) == 1 and len(legs) == 3


def test_direct_spread_book_beats_worse_implied_price():
    e = Engine(CFG)
    seed_legs(e)  # implied ask 10
    e.submit(new(3, 3, "mk", 1, "CAL", SELL, 8, 2))  # direct ask 8 is better for a buyer
    ev = e.submit(new(4, 4, "tr", 1, "CAL", BUY, 10, 2, tif=IOC))
    fs = fills(ev)
    assert len(fs) == 1 and fs[0].instrument == "CAL" and fs[0].seller == "mk" and fs[0].price == 8
    assert e.top_of_book("F1")[1] == (110, 5)  # legs untouched


def test_resting_spread_triggers_when_leg_liquidity_arrives():
    e = Engine(CFG)
    e.submit(new(1, 1, "tr", 1, "CAL", BUY, 10, 3))  # rests, nothing to trade
    assert e.top_of_book("CAL")[0] == (10, 3)
    e.submit(new(2, 2, "mm1", 1, "F1", SELL, 110, 5))
    assert not [f for f in fills(e.events) if f.instrument == "CAL"]
    ev = e.submit(new(3, 3, "mm2", 1, "F2", BUY, 100, 5))  # completes the implied price
    fs = fills(ev)
    assert {f.instrument for f in fs} == {"F1", "F2", "CAL"}
    assert all(f.buyer == "tr" for f in fs if f.instrument in ("F1", "CAL"))
    assert e.top_of_book("CAL") == (None, None)


def test_conservation_across_legs():
    e = Engine(CFG)
    seed_legs(e)
    e.submit(new(3, 3, "tr", 1, "CAL", BUY, 10, 5, tif=IOC))
    pos = {}
    for f in fills(e.events):
        if f.instrument in ("F1", "F2"):
            pos[(f.instrument, f.buyer)] = pos.get((f.instrument, f.buyer), 0) + f.qty
            pos[(f.instrument, f.seller)] = pos.get((f.instrument, f.seller), 0) - f.qty
    assert pos[("F1", "tr")] == 5 and pos[("F2", "tr")] == -5


# --- crash atomicity -------------------------------------------------------

WORKLOAD = [
    new(1, 1, "mm1", 1, "F1", SELL, 110, 4),
    new(2, 2, "mm1", 2, "F1", SELL, 111, 4),
    new(3, 3, "mm2", 1, "F2", BUY, 100, 3),
    new(4, 4, "tr", 1, "CAL", BUY, 11, 5),
    new(5, 5, "mm2", 2, "F2", BUY, 100, 6),
    new(6, 6, "tr", 2, "CAL", SELL, 5, 2, tif=IOC),
]


def _baseline():
    e = Engine(CFG, WAL(MemStore()))
    for c in WORKLOAD:
        e.submit(c)
    return e


class Spy(FaultInjector):
    def __init__(self):
        super().__init__()
        self.mid = []

    def point(self, name):
        super().point(name)
        if name == "engine.mid_exec":
            self.mid.append(self.hits)


def _probe():
    spy = Spy()
    e = Engine(CFG, WAL(MemStore(), spy), spy)
    for c in WORKLOAD:
        e.submit(c)
    return spy


def test_workload_actually_exercises_implied_executions():
    e = _baseline()
    assert len([f for f in fills(e.events) if f.instrument == "CAL"]) >= 3


@pytest.mark.parametrize("lose_unsynced", [False, True])
def test_crash_at_every_fault_point_gives_identical_outcome(lose_unsynced):
    base = _baseline()
    total = _probe().hits
    assert total > 30  # WAL points + engine points + mid-exec points
    for hit in range(1, total + 1):
        e, fault = crash_replay(CFG, WORKLOAD, hit, lose_unsynced)
        assert fault.crashes == 1, f"hit {hit} never fired"
        assert e.state_hash() == base.state_hash(), f"state diverged at hit {hit}"
        assert e.events_hash() == base.events_hash(), f"events diverged at hit {hit}"


def test_crash_between_legs_never_leaves_a_half_executed_state():
    base = _baseline()
    spy = _probe()
    assert len(spy.mid) >= 3
    for hit in spy.mid:
        for lose in (False, True):
            r, fault = crash_replay(CFG, WORKLOAD, hit, lose)
            assert fault.crashes == 1
            assert r.state_hash() == base.state_hash()
            for exec_id in {f.exec_id for f in fills(r.events)}:
                legs = [f for f in fills(r.events) if f.exec_id == exec_id]
                if any(f.instrument == "CAL" for f in legs):
                    assert {f.instrument for f in legs} == {"F1", "F2", "CAL"}
