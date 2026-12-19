"""Suivi des tâches dans Redis : Hashes, index ZSET, historique (Streams), stats.

Toutes les fonctions reçoivent un client redis-py explicite pour être testables.
"""
from __future__ import annotations

import json
import math
import time
from datetime import datetime, timezone
from typing import Any, Optional

import redis

from .models import ALL_STATUSES, TaskStatus
from .redis_config import (
    EVENTS_GLOBAL,
    INDEX_ALL,
    STATS_TIMELINE,
    get_settings,
    status_index_key,
    task_events_key,
    task_key,
    task_lock_key,
)

TERMINAL = {TaskStatus.COMPLETED.value, TaskStatus.FAILED.value}


class TaskNotFound(Exception):
    pass


class TaskConflict(Exception):
    """Action refusée dans l'état actuel de la tâche (HTTP 409)."""


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def now_ms() -> int:
    return int(time.time() * 1000)


# --------------------------------------------------------------------------
# Script Lua : libère un verrou seulement s'il appartient à l'appelant
# (fonctionnalité spécifique Redis : scripting atomique côté serveur).
# --------------------------------------------------------------------------
RELEASE_LOCK_LUA = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
"""


# --------------------------------------------------------------------------
# Script Lua : publie un message dans le stream des tâches ET mémorise son ID
# dans le Hash de la tâche, de façon atomique. Sans cela, un worker bloqué sur
# XREADGROUP peut recevoir le nouveau message avant la mise à jour de
# `stream_id`, le juger obsolète et l'acquitter : la tâche resterait PENDING.
# --------------------------------------------------------------------------
PUBLISH_LUA = """
local id = redis.call('XADD', KEYS[1], '*', unpack(ARGV))
redis.call('HSET', KEYS[2], 'stream_id', id)
return id
"""


def publish_message(pipe, task_id: str, fields: dict[str, Any]) -> None:
    """XADD tasks + HSET task:{id} stream_id (atomique). Le résultat de la
    commande (dans le pipeline) est l'ID du message."""
    args: list[str] = []
    for k, v in fields.items():
        args += [k, "" if v is None else str(v)]
    pipe.eval(PUBLISH_LUA, 2, get_settings().stream_name, task_key(task_id), *args)


def acquire_lock(r: redis.Redis, task_id: str, owner: str, ttl_ms: int) -> bool:
    """SET key owner NX PX ttl : verrou distribué avec expiration automatique."""
    return bool(r.set(task_lock_key(task_id), owner, nx=True, px=ttl_ms))


def release_lock(r: redis.Redis, task_id: str, owner: str) -> bool:
    return bool(r.eval(RELEASE_LOCK_LUA, 1, task_lock_key(task_id), owner))


# --------------------------------------------------------------------------
# Sérialisation
# --------------------------------------------------------------------------

def _load_json(value: Optional[str]) -> Any:
    if value in (None, ""):
        return None
    try:
        return json.loads(value)
    except (TypeError, ValueError):
        return value


def parse_task(data: dict[str, str]) -> dict[str, Any]:
    """Convertit un Hash Redis (tout en str) en dict typé pour l'API."""
    def opt(k: str) -> Optional[str]:
        v = data.get(k)
        return v if v not in (None, "") else None

    return {
        "task_id": data.get("task_id", ""),
        "task": data.get("task", ""),
        "task_type": data.get("task_type", "LEGACY"),
        "status": data.get("status", TaskStatus.PENDING.value),
        "params": _load_json(data.get("params")) or {},
        "created_at": opt("created_at"),
        "started_at": opt("started_at"),
        "completed_at": opt("completed_at"),
        "result": _load_json(data.get("result")),
        "error": opt("error"),
        "attempts": int(data.get("attempts") or 0),
        "manual_retries": int(data.get("manual_retries") or 0),
        "worker_id": opt("worker_id"),
        "stream_id": opt("stream_id"),
        "simulation_id": opt("simulation_id"),
    }


# --------------------------------------------------------------------------
# Historique des événements (Streams)
# --------------------------------------------------------------------------

def add_event(pipe, task_id: str, status: str, message: str,
              worker_id: Optional[str] = None) -> None:
    """XADD dans le stream de la tâche + le stream global plafonné (MAXLEN ~)."""
    s = get_settings()
    event = {
        "task_id": task_id,
        "status": status,
        "message": message,
        "worker_id": worker_id or "",
        "timestamp": now_iso(),
    }
    pipe.xadd(task_events_key(task_id), event, maxlen=200, approximate=True)
    pipe.xadd(EVENTS_GLOBAL, event, maxlen=s.events_maxlen, approximate=True)


def _event_from_entry(entry_id: str, fields: dict[str, str]) -> dict[str, Any]:
    return {
        "event_id": entry_id,
        "timestamp": fields.get("timestamp", ""),
        "status": fields.get("status", ""),
        "message": fields.get("message", ""),
        "worker_id": fields.get("worker_id") or None,
        "task_id": fields.get("task_id") or None,
    }


def get_events(r: redis.Redis, task_id: str) -> list[dict[str, Any]]:
    """XRANGE : historique complet d'une tâche, dans l'ordre chronologique."""
    if not r.exists(task_key(task_id)):
        raise TaskNotFound(task_id)
    return [_event_from_entry(i, f) for i, f in r.xrange(task_events_key(task_id))]


def recent_events(r: redis.Redis, limit: int = 20) -> list[dict[str, Any]]:
    """XREVRANGE COUNT n : dernières activités, toutes tâches confondues."""
    return [_event_from_entry(i, f) for i, f in r.xrevrange(EVENTS_GLOBAL, count=limit)]


# --------------------------------------------------------------------------
# Changement de statut (transaction MULTI/EXEC)
# --------------------------------------------------------------------------

def _move_status(pipe, task_id: str, new_status: str, score: float) -> None:
    for st in ALL_STATUSES:
        if st != new_status:
            pipe.zrem(status_index_key(st), task_id)
    pipe.zadd(status_index_key(new_status), {task_id: score})


def update_status(
    r: redis.Redis,
    task_id: str,
    new_status: str,
    message: str,
    *,
    fields: Optional[dict[str, Any]] = None,
    remove_fields: Optional[list[str]] = None,
    worker_id: Optional[str] = None,
    pipe=None,
) -> None:
    """Met à jour le Hash, les index par statut, l'historique et la timeline.

    Exécuté dans une transaction MULTI/EXEC : soit tout est écrit, soit rien.
    """
    key = task_key(task_id)
    score = float(r.hget(key, "created_ts") or now_ms())
    own_pipe = pipe is None
    p = r.pipeline(transaction=True) if own_pipe else pipe

    mapping: dict[str, Any] = {"status": new_status}
    for k, v in (fields or {}).items():
        mapping[k] = json.dumps(v) if isinstance(v, (dict, list)) else ("" if v is None else v)
    p.hset(key, mapping=mapping)
    if remove_fields:
        p.hdel(key, *remove_fields)
    _move_status(p, task_id, new_status, score)
    add_event(p, task_id, new_status, message, worker_id)
    if new_status in TERMINAL:
        minute = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M")
        p.hincrby(STATS_TIMELINE, f"{minute}|{new_status}", 1)
    if own_pipe:
        p.execute()


# --------------------------------------------------------------------------
# Lecture
# --------------------------------------------------------------------------

def get_task(r: redis.Redis, task_id: str) -> dict[str, Any]:
    data = r.hgetall(task_key(task_id))  # HGETALL
    if not data:
        raise TaskNotFound(task_id)
    data.setdefault("task_id", task_id)
    return parse_task(data)


def list_tasks(
    r: redis.Redis,
    status: Optional[str] = None,
    page: int = 1,
    page_size: int = 20,
    search: Optional[str] = None,
) -> dict[str, Any]:
    """Liste paginée, triée de la plus récente à la plus ancienne.

    - sans recherche : ZREVRANGE start stop sur l'index (pagination côté Redis) ;
    - avec recherche : filtrage du nom/identifiant côté Python (HMGET en pipeline).
    """
    index = status_index_key(status) if status else INDEX_ALL
    start = (page - 1) * page_size

    if search:
        needle = search.strip().lower()
        all_ids = r.zrevrange(index, 0, -1)
        p = r.pipeline(transaction=False)
        for tid in all_ids:
            p.hget(task_key(tid), "task")
        names = p.execute()
        matched = [
            tid for tid, name in zip(all_ids, names)
            if needle in tid.lower() or needle in (name or "").lower()
        ]
        total = len(matched)
        page_ids = matched[start:start + page_size]
    else:
        total = r.zcard(index)
        page_ids = r.zrevrange(index, start, start + page_size - 1)

    p = r.pipeline(transaction=False)
    for tid in page_ids:
        p.hgetall(task_key(tid))
    items = []
    for tid, data in zip(page_ids, p.execute()):
        if data:
            data.setdefault("task_id", tid)
            items.append(parse_task(data))

    return {
        "items": items,
        "total": total,
        "page": page,
        "page_size": page_size,
        "pages": max(1, math.ceil(total / page_size)) if total else 1,
    }


def get_stats(r: redis.Redis) -> dict[str, Any]:
    """ZCARD sur chaque index : comptage en O(1) sans parcourir les tâches."""
    p = r.pipeline(transaction=False)
    p.zcard(INDEX_ALL)
    for st in ALL_STATUSES:
        p.zcard(status_index_key(st))
    total, *counts = p.execute()
    stats: dict[str, Any] = {"total": total, **dict(zip(ALL_STATUSES, counts))}
    finished = stats["COMPLETED"] + stats["FAILED"]
    stats["success_rate"] = round(100 * stats["COMPLETED"] / finished, 1) if finished else None
    return stats


def get_timeline(r: redis.Redis, minutes: int = 30) -> list[dict[str, Any]]:
    """Nombre de tâches terminées / échouées par minute (HINCRBY côté worker)."""
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    labels = [
        datetime.fromtimestamp(now.timestamp() - 60 * i, timezone.utc).strftime("%Y-%m-%dT%H:%M")
        for i in range(minutes - 1, -1, -1)
    ]
    fields = []
    for m in labels:
        fields += [f"{m}|COMPLETED", f"{m}|FAILED"]
    values = r.hmget(STATS_TIMELINE, fields) if fields else []
    out = []
    for i, m in enumerate(labels):
        out.append({
            "minute": m,
            "COMPLETED": int(values[2 * i] or 0),
            "FAILED": int(values[2 * i + 1] or 0),
        })
    return out


# --------------------------------------------------------------------------
# Relance et suppression (contrôle de concurrence)
# --------------------------------------------------------------------------

def retry_task(r: redis.Redis, task_id: str) -> dict[str, Any]:
    """Relance une tâche FAILED.

    Utilise WATCH/MULTI/EXEC (verrouillage optimiste) : si un autre client
    modifie la tâche entre la vérification et l'écriture, la transaction est
    annulée et rejouée ; deux relances simultanées ne peuvent donc pas
    produire deux messages dans le stream.
    """
    s = get_settings()
    key = task_key(task_id)
    with r.pipeline(transaction=True) as pipe:
        while True:
            try:
                pipe.watch(key)
                data = pipe.hgetall(key)
                if not data:
                    raise TaskNotFound(task_id)
                if data.get("status") != TaskStatus.FAILED.value:
                    raise TaskConflict(
                        f"Seule une tâche FAILED peut être relancée (statut actuel : {data.get('status')})"
                    )
                manual = int(data.get("manual_retries") or 0)
                if manual >= s.max_manual_retries:
                    raise TaskConflict(
                        f"Nombre maximal de relances manuelles atteint ({s.max_manual_retries})"
                    )
                score = float(data.get("created_ts") or now_ms())
                pipe.multi()
                pipe.hset(key, mapping={
                    "status": TaskStatus.PENDING.value,
                    "attempts": 0,
                    "manual_retries": manual + 1,
                })
                pipe.hdel(key, "error", "result", "started_at", "completed_at", "worker_id")
                _move_status(pipe, task_id, TaskStatus.PENDING.value, score)
                add_event(pipe, task_id, TaskStatus.PENDING.value,
                          f"Relance manuelle n°{manual + 1} demandée via l'API")
                # XADD + HSET stream_id dans la même transaction (voir PUBLISH_LUA)
                publish_message(pipe, task_id, {
                    "task_id": task_id,
                    "task": data.get("task", ""),
                    "task_type": data.get("task_type", ""),
                    "created_at": data.get("created_at", ""),
                    "params": data.get("params", "{}"),
                    "retry": manual + 1,
                })
                pipe.execute()
                break
            except redis.WatchError:
                continue
    return get_task(r, task_id)


def delete_task(r: redis.Redis, task_id: str) -> None:
    """Supprime une tâche, sauf si elle est en cours de traitement.

    On prend le même verrou que les workers : si un worker traite la tâche,
    le verrou est déjà pris et la suppression est refusée (409).
    """
    s = get_settings()
    key = task_key(task_id)
    data = r.hgetall(key)
    if not data:
        raise TaskNotFound(task_id)
    owner = f"api-delete-{now_ms()}"
    if not acquire_lock(r, task_id, owner, 5000):
        raise TaskConflict("La tâche est en cours de traitement par un worker")
    try:
        status = r.hget(key, "status")
        if status == TaskStatus.PROCESSING.value:
            raise TaskConflict("Impossible de supprimer une tâche en cours de traitement (PROCESSING)")
        p = r.pipeline(transaction=True)
        p.delete(key, task_events_key(task_id))
        p.zrem(INDEX_ALL, task_id)
        for st in ALL_STATUSES:
            p.zrem(status_index_key(st), task_id)
        stream_id = data.get("stream_id")
        if stream_id:
            # Le message n'a plus de raison d'être traité ; s'il est encore dans
            # la PEL, le worker l'acquittera en constatant l'absence du Hash.
            p.xdel(s.stream_name, stream_id)
        sim = data.get("simulation_id")
        if sim:
            p.srem(f"simulation:{sim}:tasks", task_id)
        add_event(p, task_id, "DELETED", "Tâche supprimée via l'API")
        p.execute()
        r.delete(task_events_key(task_id))  # l'événement global est conservé
    finally:
        release_lock(r, task_id, owner)
