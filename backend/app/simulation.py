"""Campagnes de simulation : génération de N tâches fictives et suivi agrégé."""
from __future__ import annotations

import random
import uuid
from typing import Any

import redis

from .models import SimulationRequest, TaskCreate, TaskType
from .producer import create_tasks
from .redis_config import SIMULATIONS_INDEX, simulation_key, simulation_tasks_key, task_key
from .task_manager import now_iso, now_ms

REPORTS = ["Rapport des ventes", "Bilan mensuel", "Rapport d'inventaire", "Synthèse RH",
           "Rapport financier", "Tableau de bord qualité"]
FILES = ["commandes.csv", "factures.xlsx", "clients_fictifs.json", "stock.csv",
         "journal_acces.log", "catalogue.xml"]
NOTIFS = ["Rappel de réunion", "Confirmation de commande", "Alerte de stock",
          "Newsletter interne", "Réinitialisation de mot de passe", "Facture disponible"]


def build_tasks(req: SimulationRequest, rng: random.Random | None = None) -> list[TaskCreate]:
    """Répartit les tâches entre les trois types et injecte des échecs volontaires."""
    rng = rng or random.Random()
    types = list(TaskType)
    n_fail = round(req.count * req.failure_rate)
    n_transient = round(req.count * req.transient_failure_rate)
    indexes = list(range(req.count))
    rng.shuffle(indexes)
    fail_idx = set(indexes[:n_fail])
    transient_idx = set(indexes[n_fail:n_fail + n_transient])

    tasks = []
    for i in range(req.count):
        ttype = types[i % len(types)]  # répartition équilibrée
        params: dict[str, Any] = {"duration": round(rng.uniform(0.1, req.max_duration), 2)}
        if ttype is TaskType.GENERATE_REPORT:
            name = f"{rng.choice(REPORTS)} #{i + 1:03d}"
            params["format"] = rng.choice(["pdf", "xlsx", "csv"])
        elif ttype is TaskType.PROCESS_FILE:
            params["file"] = rng.choice(FILES)
            name = f"Traitement {params['file']} #{i + 1:03d}"
        else:
            name = f"{rng.choice(NOTIFS)} #{i + 1:03d}"
            params["channel"] = rng.choice(["email", "sms", "push"])
        if i in fail_idx:
            params["simulate_failure"] = True
        elif i in transient_idx:
            params["fail_probability"] = 0.5
        tasks.append(TaskCreate(task=name, task_type=ttype, params=params))
    return tasks


def start_simulation(r: redis.Redis, req: SimulationRequest) -> dict[str, Any]:
    sim_id = uuid.uuid4().hex[:12]
    tasks = build_tasks(req)
    created = create_tasks(r, tasks, simulation_id=sim_id)
    ids = [tid for tid, _ in created]
    p = r.pipeline(transaction=True)
    p.hset(simulation_key(sim_id), mapping={
        "simulation_id": sim_id,
        "count": req.count,
        "failure_rate": req.failure_rate,
        "transient_failure_rate": req.transient_failure_rate,
        "planned_failures": sum(1 for t in tasks if t.params.get("simulate_failure")),
        "created_at": now_iso(),
    })
    p.sadd(simulation_tasks_key(sim_id), *ids)
    p.zadd(SIMULATIONS_INDEX, {sim_id: now_ms()})
    p.execute()
    return get_simulation(r, sim_id)


def get_simulation(r: redis.Redis, sim_id: str) -> dict[str, Any] | None:
    meta = r.hgetall(simulation_key(sim_id))
    if not meta:
        return None
    ids = list(r.smembers(simulation_tasks_key(sim_id)))
    p = r.pipeline(transaction=False)
    for tid in ids:
        p.hmget(task_key(tid), "status", "task", "task_type", "error", "attempts", "completed_at")
    rows = p.execute()

    counts = {"PENDING": 0, "PROCESSING": 0, "COMPLETED": 0, "FAILED": 0}
    by_type: dict[str, dict[str, int]] = {}
    failed, last_done = [], None
    retried = 0
    for tid, (status, name, ttype, error, attempts, done) in zip(ids, rows):
        if status is None:
            continue
        counts[status] = counts.get(status, 0) + 1
        t = by_type.setdefault(ttype or "?", {"total": 0, "COMPLETED": 0, "FAILED": 0})
        t["total"] += 1
        if status in ("COMPLETED", "FAILED"):
            t[status] += 1
            if done and (last_done is None or done > last_done):
                last_done = done
        if int(attempts or 0) > 1:
            retried += 1
        if status == "FAILED":
            failed.append({"task_id": tid, "task": name, "error": error, "attempts": int(attempts or 0)})

    total = sum(counts.values())
    finished = counts["COMPLETED"] + counts["FAILED"]
    return {
        "simulation_id": sim_id,
        "created_at": meta.get("created_at"),
        "count": int(meta.get("count", total)),
        "planned_failures": int(meta.get("planned_failures", 0)),
        "total": total,
        "finished": finished,
        "progress": round(100 * finished / total, 1) if total else 0,
        "done": total > 0 and finished == total,
        "counts": counts,
        "by_type": by_type,
        "retried_tasks": retried,
        "success_rate": round(100 * counts["COMPLETED"] / finished, 1) if finished else None,
        "finished_at": last_done if total and finished == total else None,
        "failed_tasks": sorted(failed, key=lambda f: f["task"] or ""),
    }


def list_simulations(r: redis.Redis, limit: int = 10) -> list[dict[str, Any]]:
    ids = r.zrevrange(SIMULATIONS_INDEX, 0, limit - 1)
    p = r.pipeline(transaction=False)
    for sid in ids:
        p.hgetall(simulation_key(sid))
    return [m for m in p.execute() if m]
