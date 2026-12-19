"""Initialise Redis pour le projet (sans rien supprimer).

- XGROUP CREATE tasks task_group 0 MKSTREAM (si absent)
- Indexe les anciennes tâches créées par la première version de l'API
  (Hashes task:{stream_id} sans index) pour qu'elles apparaissent dans l'interface.

Usage : python scripts/init_redis.py
"""
import _common  # noqa: F401

from app.redis_config import INDEX_ALL, ensure_group, get_redis, get_settings, status_index_key
from app.task_manager import now_iso


def main() -> None:
    r = get_redis()
    s = get_settings()
    r.ping()
    print(f"Redis OK ({s.redis_host}:{s.redis_port}, base {s.redis_db})")
    created = ensure_group(r)
    print(f"Groupe '{s.group_name}' sur le stream '{s.stream_name}' :",
          "créé" if created else "déjà existant")

    migrated = 0
    for key in r.scan_iter("task:*", count=500):
        if r.type(key) != "hash":
            continue
        task_id = key.split(":", 1)[1]
        if r.zscore(INDEX_ALL, task_id) is not None:
            continue
        data = r.hgetall(key)
        # ID de stream "1797211810453-0" -> date de création en ms
        try:
            created_ts = int(task_id.split("-")[0])
        except ValueError:
            created_ts = 0
        status = data.get("status", "PENDING")
        updates = {"task_id": task_id, "created_ts": created_ts}
        if "task_type" not in data:
            updates["task_type"] = "LEGACY"
        if "created_at" not in data and created_ts:
            from datetime import datetime, timezone
            updates["created_at"] = datetime.fromtimestamp(
                created_ts / 1000, timezone.utc).isoformat(timespec="milliseconds")
        if "stream_id" not in data and "-" in task_id:
            updates["stream_id"] = task_id
        p = r.pipeline(transaction=True)
        p.hset(key, mapping=updates)          # ajout de champs uniquement
        p.zadd(INDEX_ALL, {task_id: created_ts})
        p.zadd(status_index_key(status), {task_id: created_ts})
        p.execute()
        migrated += 1
        print(f"  tâche existante indexée : {task_id} ({data.get('task')}, {status})")
    print(f"{migrated} ancienne(s) tâche(s) indexée(s). Terminé à {now_iso()}.")


if __name__ == "__main__":
    main()
