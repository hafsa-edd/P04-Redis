"""Reprise après erreur : Pending Entries List (XPENDING) et XCLAIM.

Un message lu avec XREADGROUP reste dans la PEL du groupe tant qu'il n'a pas
été acquitté (XACK). Si un worker meurt avant XACK, le message y reste avec
un temps d'inactivité (idle) qui augmente. Un autre worker peut alors :

1. lister les messages en attente depuis plus de `min_idle_ms` (XPENDING ... IDLE) ;
2. se les attribuer avec XCLAIM <min_idle_ms> : la commande est atomique et ne
   réussit que si le message est TOUJOURS inactif depuis min_idle_ms. Si deux
   workers tentent la récupération en même temps, un seul obtient le message
   (le premier XCLAIM remet le compteur idle à zéro) ;
3. retraiter le message puis l'acquitter (XACK).
"""
from __future__ import annotations

import logging
from typing import Any, Optional

import redis

from .redis_config import get_settings, task_lock_key

log = logging.getLogger("recovery")


def pending_summary(r: redis.Redis) -> dict[str, Any]:
    """XPENDING <stream> <group> : résumé de la PEL."""
    s = get_settings()
    try:
        info = r.xpending(s.stream_name, s.group_name)
    except redis.ResponseError:
        return {"pending": 0, "min": None, "max": None, "consumers": []}
    return {
        "pending": info.get("pending", 0),
        "min": info.get("min"),
        "max": info.get("max"),
        "consumers": [
            {"name": c["name"], "pending": int(c["pending"])} for c in info.get("consumers", [])
        ],
    }


def pending_details(r: redis.Redis, count: int = 50, min_idle_ms: Optional[int] = None) -> list[dict[str, Any]]:
    """XPENDING <stream> <group> [IDLE ms] - + count : détail des messages non acquittés."""
    s = get_settings()
    try:
        entries = r.xpending_range(s.stream_name, s.group_name, min="-", max="+",
                                   count=count, idle=min_idle_ms)
    except redis.ResponseError:
        return []
    return [
        {
            "message_id": e["message_id"],
            "consumer": e["consumer"],
            "idle_ms": int(e["time_since_delivered"]),
            "delivery_count": int(e["times_delivered"]),
        }
        for e in entries
    ]


def claim_abandoned(
    r: redis.Redis,
    consumer: str,
    min_idle_ms: Optional[int] = None,
    count: int = 10,
) -> list[dict[str, Any]]:
    """Récupère les messages abandonnés et retourne ceux effectivement obtenus.

    Retour : liste de {message_id, fields, delivery_count, previous_consumer}
    - fields = None si le message a été supprimé du stream (XDEL) : il suffit
      alors de l'acquitter.
    - Les messages dont la tâche est verrouillée (traitement encore en cours
      chez un worker vivant mais lent) ne sont pas réclamés.
    """
    s = get_settings()
    min_idle = s.claim_idle_ms if min_idle_ms is None else min_idle_ms
    candidates = pending_details(r, count=count, min_idle_ms=min_idle)
    claimed: list[dict[str, Any]] = []
    for entry in candidates:
        mid = entry["message_id"]
        # Lire le task_id sans réclamer : XRANGE id id
        rng = r.xrange(s.stream_name, min=mid, max=mid)
        fields = rng[0][1] if rng else None
        task_id = (fields or {}).get("task_id") or mid
        if fields and r.exists(task_lock_key(task_id)):
            # Un worker vivant détient encore le verrou : on ne vole pas la tâche.
            continue
        # XCLAIM atomique conditionné par min_idle_time
        result = r.xclaim(s.stream_name, s.group_name, consumer, min_idle, [mid])
        if not result and fields is not None:
            continue  # un autre worker l'a réclamé avant nous
        got_fields = result[0][1] if result else None
        log.warning(
            "XCLAIM %s (inactif %d ms, livraison n°%d, ancien consommateur %s)",
            mid, entry["idle_ms"], entry["delivery_count"] + 1, entry["consumer"],
        )
        claimed.append({
            "message_id": mid,
            "fields": got_fields,
            "delivery_count": entry["delivery_count"] + 1,
            "previous_consumer": entry["consumer"],
        })
    return claimed
