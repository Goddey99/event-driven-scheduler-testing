import threading
from typing import Callable, List
from unittest.mock import Mock

import pytest

from scheduler.core import Scheduler


class FakeClock:
    def __init__(self, t0: float = 0.0):
        self._t = float(t0)
        self._lock = threading.Lock()

    def now(self) -> float:
        with self._lock:
            return self._t

    def advance(self, dt: float) -> None:
        if dt < 0:
            raise ValueError("dt must be >= 0")
        with self._lock:
            self._t += dt


class RecordingWorker:
    def __init__(self):
        self.submissions: List[Callable[[], None]] = []
        self._lock = threading.Lock()

    def submit(self, fn: Callable[[], None]) -> None:
        with self._lock:
            self.submissions.append(fn)


def test_delayed_execution_boundary():
    clock = FakeClock(100.0)
    worker = RecordingWorker()
    scheduler = Scheduler(clock, worker)

    task = Mock()
    scheduler.schedule(task, clock.now() + 5.0)

    clock.advance(4.999)
    scheduler.tick()
    assert worker.submissions == []

    clock.advance(0.001)
    scheduler.tick()
    assert len(worker.submissions) == 1

    scheduler.tick()
    assert len(worker.submissions) == 1


@pytest.mark.parametrize("bad_time", [-1.0, float("nan"), float("inf"), -float("inf")])
def test_invalid_scheduling_times(bad_time):
    scheduler = Scheduler(FakeClock(), RecordingWorker())
    with pytest.raises(ValueError):
        scheduler.schedule(Mock(), bad_time)


def test_cancel_before_dispatch():
    clock = FakeClock(10.0)
    worker = RecordingWorker()
    scheduler = Scheduler(clock, worker)

    task_id = scheduler.schedule(Mock(), clock.now() + 1.0)
    assert scheduler.cancel(task_id)

    clock.advance(2.0)
    scheduler.tick()
    assert worker.submissions == []


def test_cancel_idempotent():
    scheduler = Scheduler(FakeClock(), RecordingWorker())
    task_id = scheduler.schedule(Mock(), 10.0)

    assert scheduler.cancel(task_id)
    assert not scheduler.cancel(task_id)
    assert not scheduler.cancel("invalid")


def test_concurrent_tick_no_duplicate_dispatch():
    clock = FakeClock()
    worker = RecordingWorker()
    scheduler = Scheduler(clock, worker)

    scheduler.schedule(Mock(), 0.0)
    barrier = threading.Barrier(8)

    def run():
        barrier.wait()
        scheduler.tick()

    threads = [threading.Thread(target=run) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(worker.submissions) == 1
