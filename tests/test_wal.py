import pytest

from detex.engine import Engine, ExchangeConfig
from detex.faults import FaultInjector, SimulatedCrash
from detex.types import BUY, SELL
from detex.wal import WAL, FileStore, MemStore, WALCorruption

from .helpers import PLAIN, new


def build(n):
    store = MemStore()
    e = Engine(PLAIN, WAL(store))
    for i in range(1, n + 1):
        e.submit(new(i, i, "t", i, "X", BUY if i % 2 else SELL, 100 + i % 3, 2))
    return store, e


def test_replay_reproduces_state_exactly():
    store, e = build(40)
    r = Engine(PLAIN, WAL(store))
    assert r.replayed == 40
    assert r.state_hash() == e.state_hash()
    assert r.events_hash() == e.events_hash()


def test_torn_tail_every_cut_point_recovers_a_prefix():
    store, _ = build(6)
    data = store.read_all()
    prev = 0
    for cut in range(len(data) + 1):
        s = MemStore()
        s.write(data[:cut])
        w = WAL(s)  # must never raise on a torn tail
        n = len(w.records())
        assert n >= prev  # monotone in the cut point
        prev = n
        assert len(s.read_all()) + w.truncated_bytes == cut
    assert prev == 7  # config + 6 commands


def test_torn_tail_is_truncated_then_appends_cleanly():
    store, _ = build(3)
    store.write(b"\x00\x00\x00\x40\x12\x34")  # garbage header fragment
    w = WAL(store)
    assert w.truncated_bytes == 6
    w.append("cmd", {"x": 1})
    assert [r.seq for r in WAL(store).records()] == [1, 2, 3, 4, 5]


def test_mid_log_corruption_is_refused_not_silently_dropped():
    store, _ = build(5)
    data = bytearray(store.read_all())
    data[20] ^= 0xFF  # flip a byte inside the first record
    s = MemStore()
    s.write(bytes(data))
    with pytest.raises(WALCorruption):
        WAL(s)


def test_config_mismatch_refused():
    store, _ = build(2)
    with pytest.raises(ValueError):
        Engine(ExchangeConfig(("Y",)), WAL(store))


def test_unsynced_tail_lost_on_crash_and_client_resubmit_is_exactly_once():
    # Find a fault hit that lands during the command's WAL append.
    probe = FaultInjector()
    Engine(PLAIN, WAL(MemStore(), probe), probe).submit(new(1, 1, "a", 1, "X", BUY, 100, 5))
    for hit in range(1, probe.hits + 1):
        store = MemStore()
        fault = FaultInjector({hit}, lose_unsynced=True)
        try:
            e = Engine(PLAIN, WAL(store, fault), fault)
        except SimulatedCrash:
            store.drop_unsynced()
            e = Engine(PLAIN, WAL(store, fault), fault)
        cmd = new(1, 1, "a", 1, "X", BUY, 100, 5)
        while True:
            try:
                e.submit(cmd)
                break
            except SimulatedCrash:
                store.drop_unsynced()
                e = Engine(PLAIN, WAL(store, fault), fault)
        assert e.top_of_book("X") == ((100, 5), None), f"hit {hit}"  # exactly once


def test_filestore_roundtrip_and_torn_tail(tmp_path):
    p = str(tmp_path / "wal.bin")
    fs = FileStore(p)
    e = Engine(PLAIN, WAL(fs))
    for i in range(1, 11):
        e.submit(new(i, i, "t", i, "X", BUY if i % 2 else SELL, 100 + i % 3, 1))
    fs.close()
    with open(p, "ab") as f:
        f.write(b"\x00\x00\x01")  # partial frame header
    fs2 = FileStore(p)
    w = WAL(fs2)
    assert w.truncated_bytes == 3
    r = Engine(PLAIN, w)
    assert r.state_hash() == e.state_hash()
    fs2.close()
