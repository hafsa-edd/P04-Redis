"""API REST FastAPI — plateforme de tâches asynchrones (P04 NoSQL / Redis Streams)."""
from __future__ import annotations

from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any, Optional

import redis
from fastapi import Depends, FastAPI, HTTPException, Query, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from . import recovery, simulation, task_manager    
from .models import (
    BulkCreated,
    SimulationRequest,
    Task,
    TaskBulkCreate,
    TaskCreate,
    TaskCreated,
    TaskEvent,
    TaskList,
    TaskStats,
    TaskStatus,
)
from .producer import create_task, create_tasks
from .redis_config import WORKERS_SET, ensure_group, get_redis, get_settings, worker_key

settings = get_settings()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    try:
        ensure_group(get_redis())  # XGROUP CREATE ... MKSTREAM si nécessaire
    except redis.RedisError:
        # L'API démarre quand même ; /health signalera l'indisponibilité de Redis.
        pass
    yield


app = FastAPI(
    lifespan=lifespan,
    title="P04 — Plateforme de tâches asynchrones",
    description=(
        "Application cliente → API REST → **Redis Streams** → Workers Python → suivi des résultats.\n\n"
        "Stream `tasks`, groupe de consommateurs `task_group`, suivi dans les Hashes `task:{id}`."
    ),
    version="1.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origins,
    allow_credentials=False,
    allow_methods=["GET", "POST", "DELETE", "OPTIONS"],
    allow_headers=["*"],
)


def redis_dep() -> redis.Redis:
    return get_redis()


@app.exception_handler(redis.ConnectionError)
@app.exception_handler(redis.TimeoutError)
async def redis_unavailable(_req: Request, exc: Exception) -> JSONResponse:
    return JSONResponse(status_code=503, content={"detail": f"Redis indisponible : {exc}"})


def _not_found(task_id: str) -> HTTPException:
    return HTTPException(status_code=404, detail=f"Tâche introuvable : {task_id}")


# ---------------------------------------------------------------- service
@app.get("/", tags=["Service"])
def root(r: redis.Redis = Depends(redis_dep)) -> dict[str, Any]:
    try:
        redis_ok = bool(r.ping())
    except redis.RedisError:
        redis_ok = False
    return {
        "message": "Bienvenue dans P04 Redis — plateforme de gestion des tâches asynchrones",
        "status": "ok",
        "redis": "up" if redis_ok else "down",
        "docs": "/docs",
    }


@app.get("/health", tags=["Service"])
def health(r: redis.Redis = Depends(redis_dep)) -> JSONResponse:
    body: dict[str, Any] = {"api": "up", "time": datetime.now(timezone.utc).isoformat()}
    try:
        r.ping()
        info = r.info("server")
        body["redis"] = {"status": "up", "version": info.get("redis_version")}
        code = 200
    except redis.RedisError as exc:
        body["redis"] = {"status": "down", "error": str(exc)}
        code = 503
    body["status"] = "ok" if code == 200 else "degraded"
    return JSONResponse(status_code=code, content=body)


# ------------------------------------------------------------------ tâches
@app.post("/tasks", response_model=TaskCreated, status_code=status.HTTP_201_CREATED, tags=["Tâches"])
def post_task(task: TaskCreate, r: redis.Redis = Depends(redis_dep)) -> dict[str, Any]:
    """Crée une tâche : HSET task:{id} + ZADD index + XADD tasks (statut PENDING)."""
    task_id, stream_id = create_task(r, task)
    return {"task_id": task_id, "status": TaskStatus.PENDING, "stream_id": stream_id}


@app.post("/tasks/bulk", response_model=BulkCreated, status_code=status.HTTP_201_CREATED, tags=["Tâches"])
def post_tasks_bulk(body: TaskBulkCreate, r: redis.Redis = Depends(redis_dep)) -> dict[str, Any]:
    """Crée plusieurs tâches dans une seule transaction MULTI/EXEC (1 à 500)."""
    created = create_tasks(r, body.tasks)
    return {"count": len(created), "task_ids": [tid for tid, _ in created]}


@app.get("/tasks", response_model=TaskList, tags=["Tâches"])
def get_tasks(
    status_filter: Optional[TaskStatus] = Query(None, alias="status", description="Filtre par statut"),
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=100),
    search: Optional[str] = Query(None, max_length=100, description="Recherche par nom ou identifiant"),
    r: redis.Redis = Depends(redis_dep),
) -> dict[str, Any]:
    return task_manager.list_tasks(
        r, status_filter.value if status_filter else None, page, page_size, search or None
    )


@app.get("/tasks/stats", response_model=TaskStats, tags=["Tâches"])
def tasks_stats(r: redis.Redis = Depends(redis_dep)) -> dict[str, Any]:
    return task_manager.get_stats(r)


@app.get("/tasks/{task_id}", response_model=Task, tags=["Tâches"])
def get_task(task_id: str, r: redis.Redis = Depends(redis_dep)) -> dict[str, Any]:
    try:
        return task_manager.get_task(r, task_id)
    except task_manager.TaskNotFound:
        raise _not_found(task_id)


@app.get("/tasks/{task_id}/events", response_model=list[TaskEvent], tags=["Tâches"])
def get_task_events(task_id: str, r: redis.Redis = Depends(redis_dep)) -> list[dict[str, Any]]:
    try:
        return task_manager.get_events(r, task_id)
    except task_manager.TaskNotFound:
        raise _not_found(task_id)


@app.post("/tasks/{task_id}/retry", response_model=Task, tags=["Tâches"])
def retry(task_id: str, r: redis.Redis = Depends(redis_dep)) -> dict[str, Any]:
    """Relance une tâche FAILED (WATCH/MULTI : pas de double relance)."""
    try:
        return task_manager.retry_task(r, task_id)
    except task_manager.TaskNotFound:
        raise _not_found(task_id)
    except task_manager.TaskConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc))


@app.delete("/tasks/{task_id}", tags=["Tâches"])
def delete(task_id: str, r: redis.Redis = Depends(redis_dep)) -> dict[str, Any]:
    """Supprime une tâche (refusé avec 409 si elle est PROCESSING)."""
    try:
        task_manager.delete_task(r, task_id)
    except task_manager.TaskNotFound:
        raise _not_found(task_id)
    except task_manager.TaskConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    return {"task_id": task_id, "deleted": True}


# --------------------------------------------------------------- activité
@app.get("/events/recent", response_model=list[TaskEvent], tags=["Suivi"])
def events_recent(limit: int = Query(20, ge=1, le=200),
                  r: redis.Redis = Depends(redis_dep)) -> list[dict[str, Any]]:
    return task_manager.recent_events(r, limit)


@app.get("/stats/timeline", tags=["Suivi"])
def stats_timeline(minutes: int = Query(30, ge=1, le=240),
                   r: redis.Redis = Depends(redis_dep)) -> list[dict[str, Any]]:
    return task_manager.get_timeline(r, minutes)


@app.get("/monitoring", tags=["Suivi"])
def monitoring(r: redis.Redis = Depends(redis_dep)) -> dict[str, Any]:
    """État du stream, du groupe, des consommateurs, de la PEL et des workers."""
    s = get_settings()
    out: dict[str, Any] = {"stats": task_manager.get_stats(r)}

    try:
        info = r.xinfo_stream(s.stream_name)  # XINFO STREAM
        out["stream"] = {
            "name": s.stream_name,
            "length": info.get("length"),
            "first_entry_id": (info.get("first-entry") or [None])[0],
            "last_entry_id": (info.get("last-entry") or [None])[0],
            "last_generated_id": info.get("last-generated-id"),
        }
    except redis.ResponseError:
        out["stream"] = {"name": s.stream_name, "length": 0}

    try:
        groups = r.xinfo_groups(s.stream_name)  # XINFO GROUPS
        out["groups"] = [
            {
                "name": g.get("name"),
                "consumers": g.get("consumers"),
                "pending": g.get("pending"),
                "last_delivered_id": g.get("last-delivered-id"),
                "lag": g.get("lag"),
            }
            for g in groups
        ]
    except redis.ResponseError:
        out["groups"] = []

    try:
        consumers = r.xinfo_consumers(s.stream_name, s.group_name)  # XINFO CONSUMERS
        out["consumers"] = [
            {"name": c.get("name"), "pending": c.get("pending"), "idle_ms": c.get("idle")}
            for c in consumers
        ]
    except redis.ResponseError:
        out["consumers"] = []

    out["pending"] = recovery.pending_summary(r)                   # XPENDING (résumé)
    out["pending_messages"] = recovery.pending_details(r, count=20)  # XPENDING (détail)

    workers = []
    names = sorted(r.smembers(WORKERS_SET))
    p = r.pipeline(transaction=False)
    for n in names:
        p.hgetall(worker_key(n))
        p.ttl(worker_key(n))
    res = p.execute()
    for i, n in enumerate(names):
        data, ttl = res[2 * i], res[2 * i + 1]
        workers.append({
            "name": n,
            "online": bool(data),
            "state": data.get("state", "offline") if data else "offline",
            "current_task": data.get("current_task") or None,
            "processed": int(data.get("processed", 0)) if data else None,
            "failed": int(data.get("failed", 0)) if data else None,
            "recovered": int(data.get("recovered", 0)) if data else None,
            "last_seen": data.get("last_seen") if data else None,
            "ttl_s": ttl if ttl and ttl > 0 else None,
        })
    workers.sort(key=lambda w: (not w["online"], w["name"]))
    out["workers"] = workers

    srv = r.info()
    out["redis"] = {
        "version": srv.get("redis_version"),
        "uptime_s": srv.get("uptime_in_seconds"),
        "connected_clients": srv.get("connected_clients"),
        "used_memory_human": srv.get("used_memory_human"),
        "total_commands_processed": srv.get("total_commands_processed"),
    }
    out["config"] = {
        "max_attempts": s.max_attempts,
        "max_manual_retries": s.max_manual_retries,
        "max_deliveries": s.max_deliveries,
        "claim_idle_ms": s.claim_idle_ms,
        "recovery_interval_s": s.recovery_interval_s,
    }
    return out


# ------------------------------------------------------------- simulation
@app.post("/simulations", status_code=status.HTTP_201_CREATED, tags=["Simulation"])
def post_simulation(req: SimulationRequest, r: redis.Redis = Depends(redis_dep)) -> dict[str, Any]:
    """Génère N tâches fictives (100 par défaut) réparties entre les 3 types."""
    return simulation.start_simulation(r, req)


@app.get("/simulations", tags=["Simulation"])
def get_simulations(limit: int = Query(10, ge=1, le=50),
                    r: redis.Redis = Depends(redis_dep)) -> list[dict[str, Any]]:
    return simulation.list_simulations(r, limit)


@app.get("/simulations/{sim_id}", tags=["Simulation"])
def get_simulation(sim_id: str, r: redis.Redis = Depends(redis_dep)) -> dict[str, Any]:
    data = simulation.get_simulation(r, sim_id)
    if data is None:
        raise HTTPException(status_code=404, detail=f"Simulation introuvable : {sim_id}")
    return data
