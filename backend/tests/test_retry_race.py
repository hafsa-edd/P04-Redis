"""Régression : un message republié (relance manuelle ou automatique) ne doit
jamais être acquitté comme « obsolète » par un worker qui le lit immédiatement.

Le bug : XADD était exécuté dans la transaction, mais `stream_id` n'était mis à
jour dans le Hash qu'APRÈS. Un worker bloqué sur XREADGROUP recevait le nouveau
message, voyait l'ancien stream_id, l'acquittait (« obsolète ») et la tâche
restait PENDING pour toujours.

Le test force cette fenêtre : le worker lit le stream juste après l'EXEC de la
transaction qui contient le XADD, avant toute commande suivante du client.
"""
import redis

from conftest import drain, make_worker

from app import task_manager as tm
from app.models import TaskCreate
from app.producer import create_task


def _read_right_after_xadd(monkeypatch, worker, outcomes):
    """Après le premier EXEC qui publie dans `tasks`, fait lire le worker."""
    original = redis.client.Pipeline.execute
    state = {"done": False}

    def execute(self, *args, **kwargs):
        published = any(c[0][0] in ("XADD", "EVALSHA", "EVAL") and "tasks" in c[0][1:4]
                        for c in self.command_stack)
        res = original(self, *args, **kwargs)
        if published and not state["done"]:
            state["done"] = True
            outcomes.extend(worker.read_once(block=50))
        return res

    monkeypatch.setattr(redis.client.Pipeline, "execute", execute)

    # XADD direct (hors pipeline) sur le client partagé
    client = worker.r
    original_xadd = client.xadd

    def xadd(*args, **kwargs):
        res = original_xadd(*args, **kwargs)
        if args and args[0] == "tasks" and not state["done"]:
            state["done"] = True
            outcomes.extend(worker.read_once(block=50))
        return res

    monkeypatch.setattr(client, "xadd", xadd)


def test_manual_retry_message_is_not_acked_as_stale(r, monkeypatch):
    worker = make_worker(r)
    tid, _ = create_task(r, TaskCreate(task="Relance", params={"duration": 0}))
    drain(worker)  # consomme le message initial
    tm.update_status(r, tid, "FAILED", "échec", fields={"error": "x"})

    outcomes = []
    _read_right_after_xadd(monkeypatch, worker, outcomes)
    tm.retry_task(r, tid)
    monkeypatch.undo()

    assert outcomes == ["completed"], outcomes
    assert r.hget(f"task:{tid}", "status") == "COMPLETED"
    assert r.xpending("tasks", "task_group")["pending"] == 0


def test_automatic_retry_message_is_not_acked_as_stale(r, monkeypatch):
    """Même fenêtre dans le worker (_handle_failure) avec plusieurs workers."""
    w1 = make_worker(r, name="w1")
    w2 = make_worker(r, name="w2")
    tid, _ = create_task(r, TaskCreate(task="Auto", params={"duration": 0, "simulate_failure": True}))

    outcomes = []
    _read_right_after_xadd(monkeypatch, w2, outcomes)
    first = w1.read_once()
    monkeypatch.undo()

    assert first == ["requeued"]
    # w2 a lu la nouvelle tentative immédiatement : elle doit être traitée, pas ignorée
    assert outcomes and outcomes[0] != "skipped_stale", outcomes
    drain(w1, w2)
    assert r.hget(f"task:{tid}", "status") == "FAILED"
    assert int(r.hget(f"task:{tid}", "attempts")) == 3
    assert r.xpending("tasks", "task_group")["pending"] == 0


def test_retried_task_is_processed_end_to_end(r):
    worker = make_worker(r)
    tid, _ = create_task(r, TaskCreate(task="Bout en bout", params={"duration": 0, "simulate_failure": True}))
    drain(worker)
    assert r.hget(f"task:{tid}", "status") == "FAILED"
    assert int(r.hget(f"task:{tid}", "attempts")) == 3

    tm.retry_task(r, tid)
    h = r.hgetall(f"task:{tid}")
    assert h["status"] == "PENDING" and h["manual_retries"] == "1"
    # le stream_id du Hash désigne bien le message publié
    assert r.xrange("tasks", min=h["stream_id"], max=h["stream_id"])
    drain(worker)
    # la tâche a été retraitée (3 nouvelles tentatives, toujours en échec simulé)
    assert r.hget(f"task:{tid}", "status") == "FAILED"
    assert int(r.hget(f"task:{tid}", "attempts")) == 3
    assert r.xpending("tasks", "task_group")["pending"] == 0
