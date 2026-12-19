"""Producteur : publication des tâches dans le Stream Redis (XADD)."""
from __future__ import annotations

import json
import uuid
from typing import Iterable, Optional

import redis

from .models import TaskCreate, TaskStatus
from .redis_config import INDEX_ALL, status_index_key, task_key
from .task_manager import add_event, now_iso, now_ms, publish_message


def _queue_task(pipe, task: TaskCreate, simulation_id: Optional[str] = None) -> str:
    """Ajoute dans le pipeline (MULTI) : Hash de suivi + index + événement + XADD."""
    task_id = str(uuid.uuid4())
    created_at = now_iso()
    created_ts = now_ms()
    params_json = json.dumps(task.params, ensure_ascii=False)

    # 1) Hash de suivi task:{id}  (HSET) — écrit AVANT le message du stream
    pipe.hset(task_key(task_id), mapping={
        "task_id": task_id,
        "task": task.task,
        "task_type": task.task_type.value,
        "status": TaskStatus.PENDING.value,
        "params": params_json,
        "created_at": created_at,
        "created_ts": created_ts,
        "attempts": 0,
        "manual_retries": 0,
        "simulation_id": simulation_id or "",
    })
    # 2) Index triés par date (ZADD) pour la pagination et le filtrage
    pipe.zadd(INDEX_ALL, {task_id: created_ts})
    pipe.zadd(status_index_key(TaskStatus.PENDING.value), {task_id: created_ts})
    # 3) Historique
    add_event(pipe, task_id, TaskStatus.PENDING.value, "Tâche créée et publiée dans le stream")
    # 4) Message dans le stream (XADD) + HSET stream_id, atomiquement (script Lua)
    #    — consommé par les workers
    publish_message(pipe, task_id, {
        "task_id": task_id,
        "task": task.task,
        "task_type": task.task_type.value,
        "created_at": created_at,
        "params": params_json,
    })
    return task_id


def create_tasks(
    r: redis.Redis, tasks: Iterable[TaskCreate], simulation_id: Optional[str] = None
) -> list[tuple[str, str]]:
    """Crée une ou plusieurs tâches dans une transaction MULTI/EXEC.

    Retourne la liste [(task_id, stream_id)].
    """
    pipe = r.pipeline(transaction=True)
    ids: list[str] = []
    for t in tasks:
        ids.append(_queue_task(pipe, t, simulation_id))
    results = pipe.execute()
    # Chaque tâche ajoute le même nombre de commandes ; la dernière est la
    # publication (XADD + HSET stream_id), qui renvoie l'ID du message.
    per_task = len(results) // len(ids) if ids else 0
    stream_ids = [results[(i + 1) * per_task - 1] for i in range(len(ids))]
    return list(zip(ids, stream_ids))


def create_task(r: redis.Redis, task: TaskCreate) -> tuple[str, str]:
    return create_tasks(r, [task])[0]
