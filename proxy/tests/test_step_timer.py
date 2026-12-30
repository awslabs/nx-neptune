# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0

import time

from nx_neptune_proxy.utils.step_timer import StepTimer


def _clock(monkeypatch, *ticks):
    it = iter(ticks)
    monkeypatch.setattr(time, "perf_counter", lambda: next(it))


def test_steps_and_total(monkeypatch):
    _clock(monkeypatch, 100.0, 102.26, 107.0, 110.04)
    timer = StepTimer()
    timer.add_step("graph_creation")
    timer.add_step("athena_import")

    assert str(timer) == (
        "1. graph_creation: 2.3s\n2. athena_import: 4.7s\nTotal: 10.0s"
    )


def test_no_steps(monkeypatch):
    _clock(monkeypatch, 5.0, 6.5)
    assert str(StepTimer()) == "Total: 1.5s"
