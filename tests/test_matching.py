from detex.engine import Engine
from detex.types import BUY, IOC, SELL, Accepted, AuctionResult, Cancelled, Rejected

from .helpers import PLAIN, cancel, fills, new


def run(cmds):
    e = Engine(PLAIN)
    for c in cmds:
        e.submit(c)
    return e


def test_price_time_priority_and_passive_price():
    e = run([
        new(1, 1, "a", 1, "X", SELL, 101, 5),
        new(2, 2, "b", 1, "X", SELL, 100, 5),
        new(3, 3, "c", 1, "X", SELL, 100, 5),
        new(4, 4, "d", 1, "X", BUY, 102, 7),
    ])
    fs = fills(e.events)
    assert [(f.seller, f.price, f.qty) for f in fs] == [("b", 100, 5), ("c", 100, 2)]
    assert e.top_of_book("X") == (None, (100, 3))


def test_partial_fill_rests_remainder():
    e = run([
        new(1, 1, "a", 1, "X", SELL, 100, 3),
        new(2, 2, "b", 1, "X", BUY, 100, 10),
    ])
    assert e.top_of_book("X") == ((100, 7), None)


def test_ioc_remainder_cancelled_not_rested():
    e = run([
        new(1, 1, "a", 1, "X", SELL, 100, 3),
        new(2, 2, "b", 1, "X", BUY, 100, 10, tif=IOC),
    ])
    assert e.top_of_book("X") == (None, None)
    c = [x for x in e.events if isinstance(x, Cancelled)]
    assert len(c) == 1 and c[0].reason == "IOC_REMAINDER" and c[0].leaves == 7


def test_cancel_and_unknown_cancel():
    e = run([
        new(1, 1, "a", 1, "X", BUY, 100, 3),
        cancel(2, 2, "a", 1),
        cancel(3, 3, "a", 1),
    ])
    assert e.top_of_book("X") == (None, None)
    assert isinstance(e.events[-1], Rejected) and e.events[-1].reason == "UNKNOWN_ORDER"


def test_validation_rejects():
    e = run([
        new(1, 1, "a", 1, "NOPE", BUY, 100, 1),
        new(2, 2, "a", 1, "X", BUY, 100, 0),
        new(3, 3, "a", 1, "X", BUY, 0, 1),
        new(4, 4, "a", 1, "X", "Z", 100, 1),
        new(5, 5, "a", 1, "X", BUY, 100, 1),
        new(6, 6, "a", 1, "X", BUY, 100, 1),
    ])
    reasons = [x.reason for x in e.events if isinstance(x, Rejected)]
    assert reasons == ["UNKNOWN_INSTRUMENT", "BAD_QTY", "BAD_PRICE", "BAD_SIDE", "DUPLICATE_CLIENT_ID"]
    assert sum(isinstance(x, Accepted) for x in e.events) == 1


def test_duplicate_cmd_id_is_idempotent():
    e = Engine(PLAIN)
    first = e.submit(new(1, 1, "a", 1, "X", BUY, 100, 3))
    again = e.submit(new(1, 1, "a", 1, "X", BUY, 100, 3))
    assert first == again
    assert e.top_of_book("X") == ((100, 3), None)
    assert len(e.events) == 1


def test_batch_auction_single_price_and_no_matching_before():
    from detex.types import OP_AUCTION, OP_NEW_BATCH, Command

    e = Engine(PLAIN)
    e.submit(new(1, 1, "b1", 1, "X", BUY, 102, 5, op=OP_NEW_BATCH))
    e.submit(new(2, 2, "s1", 1, "X", SELL, 100, 5, op=OP_NEW_BATCH))
    assert not fills(e.events)  # crossed but nothing trades before the auction
    e.submit(Command(3, 3, OP_AUCTION, instrument="X"))
    fs = fills(e.events)
    assert len(fs) == 1 and fs[0].qty == 5
    res = [x for x in e.events if isinstance(x, AuctionResult)][0]
    assert res.volume == 5 and res.price == 100  # tie broken: lowest price at min imbalance
    assert e.top_of_book("X") == (None, None)


def test_batch_auction_order_of_arrival_does_not_matter_within_batch():
    from detex.types import OP_AUCTION, OP_NEW_BATCH, Command

    def go(order):
        e = Engine(PLAIN)
        for i, (t, s, p, q) in enumerate(order, 1):
            e.submit(new(i, i, t, 1, "X", s, p, q, op=OP_NEW_BATCH))
        e.submit(Command(99, 99, OP_AUCTION, instrument="X"))
        return {(f.price, f.qty) for f in fills(e.events)}, [
            x.price for x in e.events if isinstance(x, AuctionResult)
        ]

    orders = [("a", BUY, 101, 4), ("b", SELL, 99, 4), ("c", BUY, 100, 2), ("d", SELL, 100, 2)]
    assert go(orders)[1] == go(list(reversed(orders)))[1]
