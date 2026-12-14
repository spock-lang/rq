"""
Regression test: Calling parent_a.cancel(enqueue_dependents=True) when a
dependent child also waits on another unfinished parent_b must remove parent_a
from child.dependencies_key so child is enqueued once parent_b finishes
instead of deadlocking permanently in DeferredJobRegistry.
"""
from __future__ import annotations

import fakeredis

from rq import Queue, SimpleWorker
from rq.job import Dependency, JobStatus


def _ok(x: int = 0) -> int:
    return x + 1


def test_cancel_enqueue_dependents_unblocks_multi_dependency_child() -> None:
    conn = fakeredis.FakeStrictRedis()
    q = Queue("default", connection=conn)
    p1 = q.enqueue(_ok, 1)
    p2 = q.enqueue(_ok, 2)
    child = q.enqueue(_ok, 3, depends_on=Dependency(jobs=[p1, p2]))

    assert child.get_status() == JobStatus.DEFERRED

    # Cancel p1 with enqueue_dependents=True while p2 has not yet finished.
    p1.cancel(enqueue_dependents=True)
    assert p1.get_status() == JobStatus.CANCELED
    # Child must still wait for p2 (not run prematurely).
    assert child.get_status() == JobStatus.DEFERRED

    # Now run the worker so p2 finishes; child must be enqueued and finish.
    worker = SimpleWorker([q], connection=conn)
    worker.work(burst=True, logging_level="ERROR")

    assert p2.get_status() == JobStatus.FINISHED
    assert child.get_status() == JobStatus.FINISHED
    assert len(q.deferred_job_registry) == 0
