import heapq
import math
import threading
import uuid
from dataclasses import dataclass, field
from typing import Callable, Dict, List


@dataclass(order=True)
class _Task:
    run_at: float
    seq: int
    task_id: str = field(compare=False)
    fn: Callable[[], None] = field(compare=False)


class Scheduler:
    """
    Thread-safe, event-driven scheduler.

    API used by tests:
      - Scheduler(clock, worker)
      - schedule(fn, run_at: float) -> task_id
      - cancel(task_id) -> bool
      - tick() submits due tasks via worker.submit(fn)
    """

    def __init__(self, clock, worker):
        self._clock = clock
        self._worker = worker
        self._lock = threading.Lock()

        self._seq = 0
        self._heap: List[_Task] = []
        self._tasks: Dict[str, _Task] = {}
        self._cancelled: set[str] = set()
        self._dispatched: set[str] = set()

    def schedule(self, fn: Callable[[], None], run_at: float) -> str:
        if not isinstance(run_at, (int, float)):
            raise ValueError("run_at must be a number")
        run_at = float(run_at)

        if not math.isfinite(run_at):
            raise ValueError("run_at must be finite")
        if run_at < 0:
            raise ValueError("run_at must be non-negative")

        task_id = str(uuid.uuid4())

        with self._lock:
            self._seq += 1
            t = _Task(run_at=run_at, seq=self._seq, task_id=task_id, fn=fn)
            self._tasks[task_id] = t
            heapq.heappush(self._heap, t)

        return task_id

    def cancel(self, task_id: str) -> bool:
        if not isinstance(task_id, str):
            return False

        with self._lock:
            if task_id in self._cancelled:
                return False
            if task_id in self._dispatched:
                return False
            if task_id not in self._tasks:
                return False

            self._cancelled.add(task_id)
            return True

    def tick(self) -> None:
        now = float(self._clock.now())
        due: List[_Task] = []

        # Take due tasks while holding the lock and mark as dispatched to avoid duplicates
        with self._lock:
            while self._heap and self._heap[0].run_at <= now:
                t = heapq.heappop(self._heap)
                if t.task_id in self._cancelled or t.task_id in self._dispatched:
                    continue
                self._dispatched.add(t.task_id)
                due.append(t)

        # Submit outside the lock
        for t in due:
            self._worker.submit(t.fn)
