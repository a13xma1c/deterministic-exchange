"""Deterministic crash injection.

Code under test calls ``fault.point("name")`` at interesting places (inside the
WAL write, between legs of a spread execution, ...). The injector counts
every call and raises :class:`SimulatedCrash` on the configured hit numbers,
so a test can sweep "crash at every possible point" exhaustively.
"""

from __future__ import annotations

from typing import Iterable


class SimulatedCrash(BaseException):
    """Process death. Derives from BaseException so no ``except Exception``
    in the code under test can accidentally swallow it."""


class FaultInjector:
    def __init__(self, crash_on: Iterable[int] = (), lose_unsynced: bool = False):
        self.crash_on = set(crash_on)
        # If True the harness also discards bytes that were written but never
        # fsynced when it simulates the crash. If False they survive (and may
        # leave a torn record behind).
        self.lose_unsynced = lose_unsynced
        self.hits = 0
        self.crashes = 0

    def point(self, name: str) -> None:
        self.hits += 1
        if self.hits in self.crash_on:
            self.crashes += 1
            raise SimulatedCrash(f"{name} (hit #{self.hits})")
