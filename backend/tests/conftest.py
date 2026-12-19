"""Fixtures communes.

Les tests utilisent une base Redis DÉDIÉE (TEST_REDIS_DB, 15 par défaut) et ne
touchent jamais la base des données réelles. La base de test est vidée entre
chaque test uniquement si elle est vide au départ ou porte le marqueur des tests.
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

TEST_DB = os.getenv("TEST_REDIS_DB", "15")
os.environ["REDIS_DB"] = TEST_DB
os.environ.setdefault("CLAIM_IDLE_MS", "0")
os.environ.setdefault("MAX_ATTEMPTS", "3")
os.environ.setdefault("MAX_DELIVERIES", "5")

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import redis  # noqa: E402

from app.redis_config import ensure_group, get_redis, get_settings  # noqa: E402
from app.worker import Worker  # noqa: E402

MARKER = "p04:test-db"


@pytest.fixture(scope="session")
def r() -> redis.Redis:
    get_settings.cache_clear()
    get_redis.cache_clear()
    client = get_redis()
    try:
        client.ping()
    except redis.ConnectionError:
        pytest.skip("Redis n'est pas disponible sur localhost:6379")
    assert int(TEST_DB) != 0, "Les tests ne doivent jamais utiliser la base 0"
    if client.dbsize() and not client.exists(MARKER):
        pytest.exit(f"La base Redis {TEST_DB} contient des données étrangères aux tests : arrêt.")
    return client


@pytest.fixture(autouse=True)
def clean_db(r: redis.Redis):
    r.flushdb()
    r.set(MARKER, "1")
    ensure_group(r)
    yield
    r.flushdb()
    r.set(MARKER, "1")


@pytest.fixture
def client(r):
    from fastapi.testclient import TestClient

    from app.main import app

    with TestClient(app) as c:
        yield c


def make_worker(r: redis.Redis, name: str = "test-worker", **kw) -> Worker:
    w = Worker(name=name, r=r, block_ms=50, sleep=kw.pop("sleep", lambda _s: None), **kw)
    w.setup()
    w.running = True
    return w


@pytest.fixture
def worker(r):
    return make_worker(r)


def drain(*workers: Worker, max_rounds: int = 1000) -> int:
    """Fait tourner les workers jusqu'à ce que plus aucun message n'arrive."""
    total = 0
    for _ in range(max_rounds):
        got = 0
        for w in workers:
            got += len(w.read_once(count=10, block=50))
        total += got
        if got == 0:
            break
    return total
