# detex

A deterministic exchange in pure Python (no runtime dependencies), managed with [uv](https://docs.astral.sh/uv/).

```
uv sync
uv run pytest
uv run detex compare --seeds 20          # sniper value extraction per market structure
uv run detex crash-sweep --mode batch    # crash at many points, verify identical outcome
```

## Parts

| Module | What it does |
| --- | --- |
| `wal.py`, `faults.py` | Checksummed, length-framed write-ahead log; torn-tail truncation; deterministic crash injection |
| `engine.py`, `book.py` | Price-time matching, batch auction, implied spread matching |
| `bots.py`, `sim.py`, `rng.py` | Rule-based market makers / snipers / noise traders with per-bot latency on a virtual-nanosecond event loop |

## Design

**Command sourcing.** The WAL stores the *inputs* (commands), fsynced before they are applied. The engine is a pure function of
that sequence, so recovery is just replay. A command is either durable (and replays in full) or absent (and the client resubmits;
`cmd_id` makes that idempotent). A half-applied multi-leg execution therefore cannot be reconstructed.

**Exact event ordering.** Simulation events sort by `(time_ns, rank, seq)` where `seq` is a global scheduling counter, so no two
events tie. All arithmetic is integer; the PRNG is SplitMix64 with per-bot child streams (not `random`, not `hash()`).

**Market structures**, same bots/news/seed:
`continuous`; `batch` (frequent batch auction, single clearing price, cancels act on arrival); `bump` (speed bump on aggressive IOC orders only).
Value extraction is each fill marked to true fair value at fill time (zero-sum across participants).

**Implied matching.** A spread `S = near - far` buys near / sells far against the outright books. One execution slice — both leg fills,
the spread print and all quantity changes — shares one `exec_id` and happens inside one WAL command. Resting spreads re-trade
when new leg liquidity rests.

## Limitations (read these)

- **Implied-in only.** Spread orders trade against outrights; outright orders are not matched against resting spreads' implied-out prices
  except through the sweep that fires when an outright rests. No implied-out *quoting* into the outright book.
- **Atomicity is by construction, not by two-phase commit.** There is one engine and one log, so "linked books" are atomic because
  they are one state machine. This does not model separate matching engines per book.
- **Batch auctions are outright-only**; spreads are rejected in batch mode.
- **The sniper results depend on the latency/parameter choices** in `MarketConfig`; they are an experiment harness, not a calibrated
  market model. Sniper PnL under `bump` is near zero partly because the default bump (350 µs) exceeds the makers' latency
  (~60 µs) by design — change `bump_ns` to explore the trade-off.
- **WAL durability** is tested against simulated torn writes and lost unsynced bytes (`MemStore`) and a real `FileStore` torn tail; it is
  not tested against real power loss, and a corrupted length field pointing past EOF is indistinguishable from a torn tail.
- **Log-before-apply ordering is not distinguishable by the tests.** Because a crash discards all memory and results are returned
  only after the append, apply-then-log is observably equivalent here (I checked by mutation). It would matter once results are
  published to external consumers before the append.
- Replay is O(log length); there are no snapshots/checkpoints.
- `crash-sweep` and the tests cover single crashes at sampled/all fault points plus one multi-crash run; they are not a proof.

## License

MIT, see `LICENSE`.
