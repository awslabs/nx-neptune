# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import time


class StepTimer:
    """Record how long each step of a multi-step job takes.

    The clock starts when the timer is created. Call ``add_step(name)`` when a
    step finishes; it records the time since the previous step (or the start).
    ``str(timer)`` renders a numbered breakdown plus the total.
    """

    def __init__(self) -> None:
        self._start = time.perf_counter()
        self._last = self._start
        self._steps: list[tuple[str, float]] = []

    def add_step(self, name: str) -> None:
        now = time.perf_counter()
        self._steps.append((name, now - self._last))
        self._last = now

    @property
    def total(self) -> float:
        return time.perf_counter() - self._start

    def __str__(self) -> str:
        lines = [
            f"{i}. {name}: {secs:.1f}s"
            for i, (name, secs) in enumerate(self._steps, start=1)
        ]
        lines.append(f"Total: {self.total:.1f}s")
        return "\n".join(lines)
