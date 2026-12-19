"""9. Reprise d'une tâche interrompue (XPENDING + XCLAIM)."""
import subprocess
import sys
import time
from pathlib import Path

from conftest import TEST_DB, make_worker

from app import task_manager as tm
from app.models import TaskCreate
from app.producer import create_task
from app.recovery import claim_abandoned, pending_details

BACKEND = Path(__file__).resolve().parents[1]


def simulate_crash(r, tid, consumer="worker-crash"):
    """Le worker lit le message, passe la tâche PROCESSING puis 'meurt' sans XACK."""
    msgs = r.xreadgroup("task_group", consumer, {"tasks": ">"}, count=1)
    mid = msgs[0][1][0][0]
    r.hincrby(f"task:{tid}", "attempts", 1)
    tm.update_status(r, tid, "PROCESSING", "début", fields={"worker_id": consumer})
    return mid


def test_interrupted_task_is_claimed_and_completed(r):
    tid, _ = create_task(r, TaskCreate(task="Interrompue", params={"duration": 0}))
    mid = simulate_crash(r, tid)

    # Le message reste dans la PEL, attribué au worker mort
    pending = pending_details(r)
    assert [(p["message_id"], p["consumer"]) for p in pending] == [(mid, "worker-crash")]
    assert tm.get_task(r, tid)["status"] == "PROCESSING"

    # Un autre worker détecte et récupère le message
    w2 = make_worker(r, "worker-2")
    assert w2.recover(min_idle_ms=0) == ["completed"]

    t = tm.get_task(r, tid)
    assert t["status"] == "COMPLETED" and t["worker_id"] == "worker-2" and t["attempts"] == 2
    assert pending_details(r) == []  # XACK effectué
    msgs = [e["message"] for e in tm.get_events(r, tid)]
    assert any("XCLAIM" in m for m in msgs)
    assert w2.recovered == 1


def test_min_idle_protects_recent_messages(r):
    tid, _ = create_task(r, TaskCreate(task="Récente", params={"duration": 0}))
    simulate_crash(r, tid)
    assert claim_abandoned(r, "worker-2", min_idle_ms=60_000) == []
    time.sleep(0.15)
    assert len(claim_abandoned(r, "worker-2", min_idle_ms=100)) == 1


def test_only_one_worker_wins_the_claim(r):
    tid, _ = create_task(r, TaskCreate(task="Disputée", params={"duration": 0}))
    simulate_crash(r, tid)
    time.sleep(0.05)
    first = claim_abandoned(r, "worker-a", min_idle_ms=40)
    second = claim_abandoned(r, "worker-b", min_idle_ms=40)  # idle remis à 0 par le 1er XCLAIM
    assert len(first) == 1 and second == []


def test_locked_task_is_not_stolen(r):
    tid, _ = create_task(r, TaskCreate(task="Lente", params={"duration": 0}))
    simulate_crash(r, tid)
    tm.acquire_lock(r, tid, "worker-lent-mais-vivant", 5000)
    assert claim_abandoned(r, "worker-2", min_idle_ms=0) == []
    assert pending_details(r)[0]["consumer"] == "worker-crash"


def test_poison_message_marked_failed(r, monkeypatch):
    from app.redis_config import get_settings
    monkeypatch.setattr(get_settings(), "max_deliveries", 2)
    tid, _ = create_task(r, TaskCreate(task="Poison", params={"duration": 0}))
    simulate_crash(r, tid)
    # 2 récupérations successives par des workers qui "crashent" aussi
    claim_abandoned(r, "c2", min_idle_ms=0)
    w = make_worker(r, "w-final")
    assert w.recover(min_idle_ms=0) == ["poison"]
    t = tm.get_task(r, tid)
    assert t["status"] == "FAILED" and "livraisons" in t["error"]
    assert pending_details(r) == []


def test_real_process_crash_and_recovery(r):
    """Scénario complet avec de vrais processus : kill brutal (os._exit) avant XACK."""
    tid, _ = create_task(r, TaskCreate(task="Crash réel", params={"duration": 1}))
    env = {"REDIS_DB": TEST_DB, "PATH": "/usr/bin:/bin", "LOCK_TTL_MS": "1500",
           "CLAIM_IDLE_MS": "500", "RECOVERY_INTERVAL_S": "1"}

    crash = subprocess.run(
        [sys.executable, "-m", "app.worker", "--name", "worker-crash", "--crash-after-start"],
        cwd=BACKEND, env=env, capture_output=True, text=True, timeout=30,
    )
    assert crash.returncode == 1, crash.stdout + crash.stderr
    assert tm.get_task(r, tid)["status"] == "PROCESSING"
    assert pending_details(r)[0]["consumer"] == "worker-crash"

    w2 = subprocess.Popen(
        [sys.executable, "-m", "app.worker", "--name", "worker-2"],
        cwd=BACKEND, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )
    try:
        deadline = time.time() + 20
        while time.time() < deadline and tm.get_task(r, tid)["status"] != "COMPLETED":
            time.sleep(0.2)
    finally:
        w2.terminate()  # SIGTERM : arrêt propre
        out = w2.communicate(timeout=10)[0]
    t = tm.get_task(r, tid)
    assert t["status"] == "COMPLETED", out
    assert t["worker_id"] == "worker-2"
    assert pending_details(r) == []
    assert "arrêté proprement" in out
