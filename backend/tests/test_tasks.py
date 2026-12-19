"""Tests du suivi des tâches (Hashes, index ZSET, transactions)."""
import threading

from app import task_manager as tm
from app.models import TaskCreate
from app.producer import create_task, create_tasks
from app.redis_config import status_index_key


def test_status_change_moves_indexes_and_logs_event(r):
    tid, _ = create_task(r, TaskCreate(task="Indexation"))
    assert r.zscore(status_index_key("PENDING"), tid) is not None

    tm.update_status(r, tid, "PROCESSING", "début", fields={"worker_id": "w1"}, worker_id="w1")
    assert r.zscore(status_index_key("PENDING"), tid) is None
    assert r.zscore(status_index_key("PROCESSING"), tid) is not None
    assert r.hget(f"task:{tid}", "worker_id") == "w1"

    tm.update_status(r, tid, "COMPLETED", "fin", fields={"result": {"ok": True}},
                     remove_fields=["worker_id"])
    task = tm.get_task(r, tid)
    assert task["status"] == "COMPLETED" and task["result"] == {"ok": True}
    assert task["worker_id"] is None  # HDEL
    assert [e["status"] for e in tm.get_events(r, tid)] == ["PENDING", "PROCESSING", "COMPLETED"]
    assert sum(tl["COMPLETED"] for tl in tm.get_timeline(r, 2)) == 1


def test_bulk_is_one_transaction_and_returns_stream_ids(r):
    created = create_tasks(r, [TaskCreate(task=f"T{i}") for i in range(10)])
    assert len(created) == 10
    for tid, sid in created:
        assert r.hget(f"task:{tid}", "stream_id") == sid
    assert r.xlen("tasks") == 10
    assert tm.get_stats(r)["PENDING"] == 10


def test_concurrent_retries_create_only_one_message(r):
    """WATCH/MULTI : 10 relances simultanées -> 1 seule réussit."""
    tid, _ = create_task(r, TaskCreate(task="Concurrence"))
    tm.update_status(r, tid, "FAILED", "échec", fields={"error": "x"})
    before = r.xlen("tasks")

    ok, conflicts = [], []

    def go():
        try:
            tm.retry_task(r, tid)
            ok.append(1)
        except tm.TaskConflict:
            conflicts.append(1)

    threads = [threading.Thread(target=go) for _ in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(ok) == 1 and len(conflicts) == 9
    assert r.xlen("tasks") == before + 1


def test_manual_retry_limit(r, monkeypatch):
    from app.redis_config import get_settings
    monkeypatch.setattr(get_settings(), "max_manual_retries", 1)
    tid, _ = create_task(r, TaskCreate(task="Limite"))
    tm.update_status(r, tid, "FAILED", "échec")
    tm.retry_task(r, tid)
    tm.update_status(r, tid, "FAILED", "échec encore")
    try:
        tm.retry_task(r, tid)
        raise AssertionError("la 2e relance aurait dû être refusée")
    except tm.TaskConflict as exc:
        assert "maximal" in str(exc)


def test_lock_release_only_by_owner(r):
    assert tm.acquire_lock(r, "abc", "w1", 5000)
    assert not tm.acquire_lock(r, "abc", "w2", 5000)   # SET NX
    assert not tm.release_lock(r, "abc", "w2")         # Lua : pas propriétaire
    assert tm.release_lock(r, "abc", "w1")
    assert tm.acquire_lock(r, "abc", "w2", 5000)
