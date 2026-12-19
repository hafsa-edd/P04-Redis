"""Configuration centralisée (variables d'environnement) et connexion Redis."""
from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path

import redis

try:  # python-dotenv est optionnel
    from dotenv import load_dotenv

    load_dotenv(Path(__file__).resolve().parents[1] / ".env")
except ImportError:  # pragma: no cover
    pass


def _int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, default))
    except ValueError:
        return default


class Settings:
    """Paramètres de l'application, lus depuis l'environnement (aucun secret en dur)."""

    def __init__(self) -> None:
        self.redis_host = os.getenv("REDIS_HOST", "localhost")
        self.redis_port = _int("REDIS_PORT", 6379)
        self.redis_db = _int("REDIS_DB", 0)
        self.redis_password = os.getenv("REDIS_PASSWORD") or None
        self.redis_socket_timeout = float(os.getenv("REDIS_SOCKET_TIMEOUT", "10"))

        # Noms imposés par le sujet
        self.stream_name = os.getenv("STREAM_NAME", "tasks")
        self.group_name = os.getenv("GROUP_NAME", "task_group")

        # Worker
        self.max_attempts = _int("MAX_ATTEMPTS", 3)            # tentatives automatiques
        self.max_manual_retries = _int("MAX_MANUAL_RETRIES", 3)  # relances via l'API
        self.max_deliveries = _int("MAX_DELIVERIES", 5)        # livraisons max d'un message (poison)
        self.claim_idle_ms = _int("CLAIM_IDLE_MS", 20000)      # inactivité avant XCLAIM
        self.lock_ttl_ms = _int("LOCK_TTL_MS", 15000)          # verrou anti double-traitement
        self.recovery_interval_s = _int("RECOVERY_INTERVAL_S", 10)
        self.heartbeat_ttl_s = _int("HEARTBEAT_TTL_S", 15)

        # Historique
        self.events_maxlen = _int("EVENTS_MAXLEN", 1000)

        # API
        self.cors_origins = [
            o.strip()
            for o in os.getenv(
                "CORS_ORIGINS", "http://localhost:5173,http://127.0.0.1:5173"
            ).split(",")
            if o.strip()
        ]


@lru_cache
def get_settings() -> Settings:
    return Settings()


@lru_cache
def get_redis() -> redis.Redis:
    """Client Redis partagé (pool de connexions, timeouts, health check)."""
    s = get_settings()
    return redis.Redis(
        host=s.redis_host,
        port=s.redis_port,
        db=s.redis_db,
        password=s.redis_password,
        decode_responses=True,
        socket_connect_timeout=5,
        socket_timeout=s.redis_socket_timeout,
        health_check_interval=30,
    )


def ensure_group(r: redis.Redis | None = None) -> bool:
    """XGROUP CREATE ... MKSTREAM : crée le stream et le groupe s'ils n'existent pas.

    Retourne True si le groupe vient d'être créé.
    """
    r = r or get_redis()
    s = get_settings()
    try:
        r.xgroup_create(s.stream_name, s.group_name, id="0", mkstream=True)
        return True
    except redis.exceptions.ResponseError as exc:
        if "BUSYGROUP" in str(exc):
            return False
        raise


# --- Noms des clés Redis (documentés dans docs/redis_model.md) ---------------

def task_key(task_id: str) -> str:
    return f"task:{task_id}"


def task_events_key(task_id: str) -> str:
    return f"events:task:{task_id}"


def task_lock_key(task_id: str) -> str:
    return f"lock:task:{task_id}"


INDEX_ALL = "tasks:index"                 # ZSET  task_id -> created_at (ms)
EVENTS_GLOBAL = "events:global"           # STREAM activité récente (plafonné)
WORKERS_SET = "workers"                   # SET   noms des workers connus
STATS_TIMELINE = "stats:timeline"         # HASH  "minute|STATUS" -> compteur
SIMULATIONS_INDEX = "simulations:index"   # ZSET  simulation_id -> date


def status_index_key(status: str) -> str:
    return f"tasks:status:{status}"       # ZSET  task_id -> created_at (ms)


def worker_key(name: str) -> str:
    return f"worker:{name}"               # HASH  avec TTL (heartbeat)


def simulation_key(sim_id: str) -> str:
    return f"simulation:{sim_id}"


def simulation_tasks_key(sim_id: str) -> str:
    return f"simulation:{sim_id}:tasks"
