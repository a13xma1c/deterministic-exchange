"""Command line: compare market structures and sweep crash points.

    uv run detex compare --seeds 20
    uv run detex crash-sweep --mode batch --seed 3
"""

from __future__ import annotations

import argparse
import sys

from .faults import FaultInjector
from .sim import MODES, MarketConfig, compare_modes, run_market, run_with_wal
from .wal import MemStore


def _mean(xs: list[int]) -> float:
    return sum(xs) / len(xs) if xs else 0.0


def cmd_compare(args: argparse.Namespace) -> int:
    results = compare_modes(range(1, args.seeds + 1), duration_ns=args.duration_ms * 1_000_000)
    print(f"{args.seeds} seeds, {args.duration_ms} ms virtual time each\n")
    hdr = f"{'mode':<12}{'sniper pnl':>12}{'sniper vol':>12}{'maker pnl':>12}{'noise pnl':>12}{'fills':>8}"
    print(hdr)
    print("-" * len(hdr))
    for mode in MODES:
        rs = results[mode]
        print(
            f"{mode:<12}"
            f"{_mean([r.pnl.get('sniper', 0) for r in rs]):>12.1f}"
            f"{_mean([r.volume.get('sniper', 0) for r in rs]):>12.1f}"
            f"{_mean([r.pnl.get('mm', 0) for r in rs]):>12.1f}"
            f"{_mean([r.pnl.get('noise', 0) for r in rs]):>12.1f}"
            f"{_mean([r.fills for r in rs]):>8.1f}"
        )
    print("\n(mean per seed; pnl in ticks*lots marked to true fair value at fill time)")
    return 0


def cmd_crash_sweep(args: argparse.Namespace) -> int:
    cfg = MarketConfig(mode=args.mode, seed=args.seed, duration_ns=args.duration_ms * 1_000_000)
    base = run_with_wal(cfg)
    probe = FaultInjector()
    run_market(cfg, MemStore(), probe)
    total = probe.hits
    step = max(1, total // args.max_points)
    bad = 0
    tested = 0
    for lose in (False, True):
        for n in range(1, total + 1, step):
            r = run_market(cfg, MemStore(), FaultInjector({n}, lose_unsynced=lose))
            tested += 1
            if r.fingerprint() != base.fingerprint():
                bad += 1
                print(f"MISMATCH crash at hit {n} lose_unsynced={lose}")
    print(f"{tested} crash scenarios over {total} fault points: {bad} mismatches")
    return 1 if bad else 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="detex")
    sub = p.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("compare", help="sniper value extraction per market structure")
    c.add_argument("--seeds", type=int, default=20)
    c.add_argument("--duration-ms", type=int, default=100)
    c.set_defaults(fn=cmd_compare)
    s = sub.add_parser("crash-sweep", help="crash at fault points; verify identical outcome")
    s.add_argument("--mode", choices=MODES, default="continuous")
    s.add_argument("--seed", type=int, default=1)
    s.add_argument("--duration-ms", type=int, default=20)
    s.add_argument("--max-points", type=int, default=200)
    s.set_defaults(fn=cmd_crash_sweep)
    args = p.parse_args(argv)
    return args.fn(args)


if __name__ == "__main__":
    sys.exit(main())
