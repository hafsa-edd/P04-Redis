"""Tests du worker : Consumer Group, XREADGROUP, XACK, échecs, idempotence."""
import random

from conftest import drain, make_worker

from app import task_manager as tm
from app.models import SimulationRequest, TaskCreate
from app.producer import create_task
from app.simulation import get_simulation, start_simulation


def pel_count(r):
    return r.xpending("tasks", "task_group")["pending"]


# 6. Consumer Groups
def test_consumer_group_exists_and_distributes(r):
    groups = r.xinfo_groups("tasks")
    assert groups[0]["name"] == "task_group"

    for i in range(4):
        create_task(r, TaskCreate(task=f"T{i}", params={"duration": 0}))
    w1, w2 = make_worker(r, "w1"), make_worker(r, "w2")
    w1.read_once(count=2)
    w2.read_once(count=2)
    # Chaque message n'est livré qu'à UN consommateur du groupe
    consumers = {c["name"]: c for c in r.xinfo_consumers("tasks", "task_group")}
    assert set(consumers) == {"w1", "w2"}
    workers = {tm.get_task(r, tid)["worker_id"] for tid in r.zrange("tasks:index", 0, -1)}
    assert workers == {"w1", "w2"}
    assert tm.get_stats(r)["COMPLETED"] == 4


# 7. Accusés de réception : XACK seulement APRÈS l'enregistrement du résultat
def test_xack_only_after_result_saved(r):
    tid, _ = create_task(r, TaskCreate(task="Ack", params={"duration": 1}))
    seen = []

    def spy_sleep(_s):
        # Pendant le traitement : message toujours en PEL et statut PROCESSING
        seen.append((pel_count(r), r.hget(f"task:{tid}", "status")))

    w = make_worker(r, sleep=spy_sleep)
    assert w.read_once() == ["completed"]
    assert seen and all(s == (1, "PROCESSING") for s in seen)
    assert pel_count(r) == 0  # acquitté à la fin
    assert r.hget(f"task:{tid}", "result")


def test_status_transitions(r, worker):
    tid, _ = create_task(r, TaskCreate(task="Fichier", task_type="PROCESS_FILE",
                                       params={"duration": 0, "file": "a.csv"}))
    assert tm.get_task(r, tid)["status"] == "PENDING"
    worker.read_once()
    t = tm.get_task(r, tid)
    assert t["status"] == "COMPLETED" and t["attempts"] == 1
    assert t["result"]["file"] == "a.csv"


# 8. Simulation d'un échec
def test_failure_retries_then_failed(r, worker):
    tid, _ = create_task(r, TaskCreate(task="KO", params={"duration": 0, "simulate_failure": True}))
    assert worker.read_once() == ["requeued"]
    assert tm.get_task(r, tid)["status"] == "PENDING"
    assert pel_count(r) == 0  # l'ancien message est acquitté, un nouveau est publié
    drain(worker)
    t = tm.get_task(r, tid)
    assert t["status"] == "FAILED" and t["attempts"] == 3
    assert "Échec simulé" in t["error"]
    assert pel_count(r) == 0
    statuses = [e["status"] for e in tm.get_events(r, tid)]
    assert statuses.count("PROCESSING") == 3 and statuses[-1] == "FAILED"


def test_transient_failure_can_recover(r, worker, monkeypatch):
    seq = iter([0.1, 0.9])  # 1re tentative : échec ; 2e : succès
    monkeypatch.setattr(random, "random", lambda: next(seq))
    tid, _ = create_task(r, TaskCreate(task="Instable", params={"duration": 0, "fail_probability": 0.5}))
    assert worker.read_once() == ["requeued"]
    assert worker.read_once() == ["completed"]
    t = tm.get_task(r, tid)
    assert t["status"] == "COMPLETED" and t["attempts"] == 2


def test_duplicate_message_is_not_processed_twice(r, worker):
    tid, sid = create_task(r, TaskCreate(task="Unique", params={"duration": 0}))
    worker.read_once()
    # Un doublon du même message (ex. republication) est acquitté sans retraitement
    r.xadd("tasks", {"task_id": tid, "task": "Unique", "task_type": "GENERATE_REPORT"})
    assert worker.read_once() == ["skipped_done"]
    assert tm.get_task(r, tid)["attempts"] == 1
    assert pel_count(r) == 0


def test_locked_task_is_not_executed_concurrently(r, worker):
    tid, _ = create_task(r, TaskCreate(task="Verrou", params={"duration": 0}))
    tm.acquire_lock(r, tid, "autre-worker", 5000)
    assert worker.read_once() == ["locked"]
    assert pel_count(r) == 1  # non acquitté : sera repris plus tard
    assert tm.get_task(r, tid)["attempts"] == 0


def test_deleted_task_message_is_acked(r, worker):
    tid, _ = create_task(r, TaskCreate(task="Supprimée"))
    r.delete(f"task:{tid}")
    assert worker.read_once() == ["skipped_missing"]
    assert pel_count(r) == 0


def test_heartbeat_has_ttl(r, worker):
    assert r.ttl("worker:test-worker") > 0
    assert r.sismember("workers", "test-worker")


# 10. Simulation de 100 tâches
def test_simulation_100_tasks(r):
    sim = start_simulation(r, SimulationRequest(count=100, failure_rate=0.05,
                                                transient_failure_rate=0.1, max_duration=0))
    assert sim["total"] == 100
    types = {k: v["total"] for k, v in sim["by_type"].items()}
    assert types == {"GENERATE_REPORT": 34, "PROCESS_FILE": 33, "SEND_NOTIFICATION": 33}

    workers = [make_worker(r, f"sim-w{i}") for i in range(3)]
    drain(*workers)

    sim = get_simulation(r, sim["simulation_id"])
    assert sim["done"] and sim["finished"] == 100
    assert sim["counts"]["PENDING"] == 0 and sim["counts"]["PROCESSING"] == 0
    assert sim["counts"]["FAILED"] >= 5               # les 5 échecs définitifs voulus
    assert sim["counts"]["COMPLETED"] + sim["counts"]["FAILED"] == 100
    assert pel_count(r) == 0
    assert sum(w.processed + w.failed for w in workers) == 100
