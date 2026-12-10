from detex.faults import FaultInjector
from detex.sim import BATCH, BUMP, CONTINUOUS, MODES, MarketConfig, compare_modes, run_market, run_with_wal
from detex.wal import MemStore
from detex.rng import Rng


def test_rng_is_fixed_forever():
    r = Rng(1)
    assert [r.next_u64() for _ in range(3)] == [
        10451216379200822465, 13757245211066428519, 17911839290282890590,
    ]


def test_rng_children_are_independent_of_creation_order():
    a = Rng(7)
    x1 = a.child("x").next_u64()
    a.child("y")
    assert Rng(7).child("x").next_u64() == x1


def test_same_seed_same_result_every_mode():
    for m in MODES:
        cfg = MarketConfig(mode=m, seed=5, duration_ns=20_000_000)
        assert run_market(cfg).fingerprint() == run_market(cfg).fingerprint()


def test_wal_does_not_change_outcome():
    cfg = MarketConfig(mode=CONTINUOUS, seed=4, duration_ns=20_000_000)
    assert run_market(cfg).fingerprint() == run_with_wal(cfg).fingerprint()


def test_different_seeds_differ():
    a = run_market(MarketConfig(seed=1, duration_ns=20_000_000))
    b = run_market(MarketConfig(seed=2, duration_ns=20_000_000))
    assert a.events_hash != b.events_hash


def test_pnl_is_zero_sum():
    for m in MODES:
        r = run_market(MarketConfig(mode=m, seed=3, duration_ns=30_000_000))
        assert sum(r.pnl.values()) == 0


def test_market_structure_ordering_of_sniper_extraction():
    """Fast snipers extract most under continuous matching, less under frequent
    batch auctions, and almost nothing behind a speed bump longer than the
    makers' latency advantage gap."""
    res = compare_modes(range(1, 9), duration_ns=60_000_000)
    mean = {m: sum(r.sniper_pnl for r in rs) / len(rs) for m, rs in res.items()}
    assert mean[CONTINUOUS] > 0
    assert mean[BATCH] < mean[CONTINUOUS]
    assert mean[BUMP] < mean[BATCH]


def test_simulated_crashes_do_not_change_the_market_outcome():
    for mode in MODES:
        cfg = MarketConfig(mode=mode, seed=2, duration_ns=15_000_000)
        base = run_with_wal(cfg)
        probe = FaultInjector()
        run_market(cfg, MemStore(), probe)
        step = max(1, probe.hits // 40)
        for lose in (False, True):
            for n in range(1, probe.hits + 1, step):
                f = FaultInjector({n}, lose_unsynced=lose)
                r = run_market(cfg, MemStore(), f)
                assert f.crashes == 1 and r.crashes == 1
                assert r.fingerprint() == base.fingerprint(), (mode, n, lose)


def test_multiple_crashes_in_one_run():
    cfg = MarketConfig(mode=BATCH, seed=6, duration_ns=15_000_000)
    base = run_with_wal(cfg)
    f = FaultInjector({7, 100, 400, 401, 900}, lose_unsynced=True)
    r = run_market(cfg, MemStore(), f)
    assert r.crashes >= 4
    assert r.fingerprint() == base.fingerprint()
