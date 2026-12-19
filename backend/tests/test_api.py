"""Tests de l'API REST (FastAPI TestClient + Redis réel, base de test)."""
from conftest import drain, make_worker


def create(client, name="Rapport test", ttype="GENERATE_REPORT", params=None):
    resp = client.post("/tasks", json={"task": name, "task_type": ttype, "params": params or {"duration": 0}})
    assert resp.status_code == 201, resp.text
    return resp.json()


# 1. Disponibilité de l'API
def test_root_and_health(client):
    resp = client.get("/")
    assert resp.status_code == 200
    assert resp.json()["status"] == "ok"
    assert resp.json()["redis"] == "up"

    health = client.get("/health")
    assert health.status_code == 200
    assert health.json()["redis"]["status"] == "up"


def test_swagger_available(client):
    assert client.get("/docs").status_code == 200
    assert "/tasks/{task_id}/retry" in client.get("/openapi.json").json()["paths"]


# 2. Création d'une tâche
def test_create_task_writes_hash_and_stream(client, r):
    body = create(client, "Rapport ventes", params={"duration": 0, "format": "pdf"})
    assert body["status"] == "PENDING"
    tid = body["task_id"]

    h = r.hgetall(f"task:{tid}")
    assert h["status"] == "PENDING" and h["task"] == "Rapport ventes"
    assert h["stream_id"] == body["stream_id"]

    entries = r.xrange("tasks", min=body["stream_id"], max=body["stream_id"])
    assert entries[0][1]["task_id"] == tid
    assert entries[0][1]["task_type"] == "GENERATE_REPORT"
    assert "created_at" in entries[0][1]


def test_create_task_validation(client):
    assert client.post("/tasks", json={"task": ""}).status_code == 422
    assert client.post("/tasks", json={"task": "   "}).status_code == 422
    assert client.post("/tasks", json={"task": "x", "task_type": "HACK"}).status_code == 422
    assert client.post("/tasks", json={"task": "x", "params": {"duration": 999}}).status_code == 422
    assert client.post("/tasks", json={"task": "x", "params": {"fail_probability": 2}}).status_code == 422
    assert client.post("/tasks", json={"task": "x" * 201}).status_code == 422


# 3. Lecture d'une tâche
def test_get_task(client):
    tid = create(client, "Notif", "SEND_NOTIFICATION")["task_id"]
    resp = client.get(f"/tasks/{tid}")
    assert resp.status_code == 200
    data = resp.json()
    assert data["task_id"] == tid and data["task_type"] == "SEND_NOTIFICATION"
    assert data["created_at"] and data["completed_at"] is None
    assert client.get("/tasks/inexistant").status_code == 404


# 4. Filtrage et pagination
def test_list_filter_pagination_and_search(client, r):
    ids = [create(client, f"Tâche {i}")["task_id"] for i in range(5)]
    w = make_worker(r)
    w.read_once(count=2, block=50)  # 2 tâches traitées

    all_ = client.get("/tasks", params={"page_size": 2}).json()
    assert all_["total"] == 5 and all_["pages"] == 3 and len(all_["items"]) == 2
    assert all_["items"][0]["task"] == "Tâche 4"  # plus récente d'abord

    done = client.get("/tasks", params={"status": "COMPLETED"}).json()
    assert done["total"] == 2
    assert {t["status"] for t in done["items"]} == {"COMPLETED"}
    assert client.get("/tasks", params={"status": "PENDING"}).json()["total"] == 3
    assert client.get("/tasks", params={"status": "NIMPORTE"}).status_code == 422

    found = client.get("/tasks", params={"search": "tâche 3"}).json()
    assert found["total"] == 1 and found["items"][0]["task_id"] == ids[3]
    by_id = client.get("/tasks", params={"search": ids[1][:8]}).json()
    assert by_id["items"][0]["task_id"] == ids[1]


def test_stats(client, r):
    for i in range(3):
        create(client, f"ok {i}")
    create(client, "ko", params={"duration": 0, "simulate_failure": True})
    drain(make_worker(r))
    stats = client.get("/tasks/stats").json()
    assert stats == {"total": 4, "PENDING": 0, "PROCESSING": 0, "COMPLETED": 3,
                     "FAILED": 1, "success_rate": 75.0}


def test_bulk(client, r):
    resp = client.post("/tasks/bulk", json={"tasks": [
        {"task": "A", "task_type": "PROCESS_FILE"},
        {"task": "B", "task_type": "SEND_NOTIFICATION"},
        {"task": "C"},
    ]})
    assert resp.status_code == 201
    assert resp.json()["count"] == 3
    assert r.xlen("tasks") == 3
    assert client.post("/tasks/bulk", json={"tasks": []}).status_code == 422
    assert client.post("/tasks/bulk", json={"tasks": [{"task": ""}]}).status_code == 422


# 5. Changements de statut visibles via l'API + historique
def test_events_history(client, r):
    tid = create(client)["task_id"]
    drain(make_worker(r))
    events = client.get(f"/tasks/{tid}/events").json()
    assert [e["status"] for e in events] == ["PENDING", "PROCESSING", "COMPLETED"]
    task = client.get(f"/tasks/{tid}").json()
    assert task["status"] == "COMPLETED" and task["worker_id"] == "test-worker"
    assert task["result"]["report_file"].startswith("reports/")
    assert task["started_at"] and task["completed_at"]
    assert client.get("/tasks/nope/events").status_code == 404
    recent = client.get("/events/recent").json()
    assert recent[0]["task_id"] == tid and recent[0]["status"] == "COMPLETED"


def test_retry_rules(client, r):
    tid = create(client, params={"duration": 0, "simulate_failure": True})["task_id"]
    # Une tâche PENDING ne peut pas être relancée
    assert client.post(f"/tasks/{tid}/retry").status_code == 409
    drain(make_worker(r))
    assert client.get(f"/tasks/{tid}").json()["status"] == "FAILED"

    resp = client.post(f"/tasks/{tid}/retry")
    assert resp.status_code == 200
    assert resp.json()["status"] == "PENDING" and resp.json()["manual_retries"] == 1
    # Double clic : la 2e relance est refusée (plus FAILED)
    assert client.post(f"/tasks/{tid}/retry").status_code == 409
    assert client.post("/tasks/nope/retry").status_code == 404


def test_delete(client, r):
    tid = create(client)["task_id"]
    stream_id = r.hget(f"task:{tid}", "stream_id")
    resp = client.delete(f"/tasks/{tid}")
    assert resp.status_code == 200
    assert not r.exists(f"task:{tid}")
    assert r.xrange("tasks", min=stream_id, max=stream_id) == []
    assert client.get("/tasks/stats").json()["total"] == 0
    assert client.delete(f"/tasks/{tid}").status_code == 404


def test_delete_refused_while_processing(client, r):
    tid = create(client)["task_id"]
    r.hset(f"task:{tid}", "status", "PROCESSING")
    r.set(f"lock:task:{tid}", "worker-x", px=5000)
    assert client.delete(f"/tasks/{tid}").status_code == 409
    r.delete(f"lock:task:{tid}")
    assert client.delete(f"/tasks/{tid}").status_code == 409  # statut PROCESSING
    assert r.exists(f"task:{tid}")


def test_monitoring(client, r):
    create(client)
    w = make_worker(r, "mon-worker")
    r.xreadgroup("task_group", "mon-worker", {"tasks": ">"}, count=1)  # lu, pas acquitté
    data = client.get("/monitoring").json()
    assert data["stream"]["length"] == 1
    assert data["groups"][0]["name"] == "task_group"
    assert data["pending"]["pending"] == 1
    assert data["pending_messages"][0]["consumer"] == "mon-worker"
    assert any(wk["name"] == "mon-worker" and wk["online"] for wk in data["workers"])
    assert w.name == "mon-worker"


def test_simulation_endpoint(client, r):
    resp = client.post("/simulations", json={"count": 12, "failure_rate": 0.25,
                                              "transient_failure_rate": 0, "max_duration": 0})
    assert resp.status_code == 201
    sim = resp.json()
    assert sim["total"] == 12 and sim["planned_failures"] == 3 and not sim["done"]
    drain(make_worker(r))
    sim = client.get(f"/simulations/{sim['simulation_id']}").json()
    assert sim["done"] and sim["counts"]["COMPLETED"] == 9 and sim["counts"]["FAILED"] == 3
    assert client.get("/simulations").json()[0]["simulation_id"] == sim["simulation_id"]
    assert client.get("/simulations/inconnue").status_code == 404
    assert client.post("/simulations", json={"count": 0}).status_code == 422
