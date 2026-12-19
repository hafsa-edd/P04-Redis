"""Traitements simulés exécutés par le worker (aucun service externe réel)."""
from __future__ import annotations

import hashlib
import random
import time
from datetime import datetime, timezone
from typing import Any, Callable


class SimulatedError(Exception):
    """Erreur volontaire servant à démontrer la gestion des échecs."""


DEFAULT_DURATION = {
    "GENERATE_REPORT": 2.0,
    "PROCESS_FILE": 1.5,
    "SEND_NOTIFICATION": 0.5,
}


def _duration(task_type: str, params: dict[str, Any]) -> float:
    try:
        return max(0.0, min(30.0, float(params.get("duration", DEFAULT_DURATION.get(task_type, 1.0)))))
    except (TypeError, ValueError):
        return DEFAULT_DURATION.get(task_type, 1.0)


def _maybe_fail(task_name: str, params: dict[str, Any], attempt: int) -> None:
    if params.get("simulate_failure"):
        raise SimulatedError(f"Échec simulé du traitement « {task_name} » (tentative {attempt})")
    p = float(params.get("fail_probability", 0) or 0)
    if p and random.random() < p:
        raise SimulatedError(f"Erreur aléatoire simulée (probabilité {p:.0%}, tentative {attempt})")


def generate_report(name: str, params: dict[str, Any]) -> dict[str, Any]:
    rows = random.randint(200, 5000)
    fmt = str(params.get("format", "pdf")).lower()
    slug = "".join(c if c.isalnum() else "_" for c in name.lower())[:40]
    return {
        "report_file": f"reports/{slug}.{fmt}",
        "format": fmt,
        "period": params.get("period", datetime.now(timezone.utc).strftime("%Y-%m")),
        "rows_analyzed": rows,
        "pages": max(1, rows // 250),
        "total_amount_eur": round(random.uniform(1_000, 250_000), 2),
    }


def process_file(name: str, params: dict[str, Any]) -> dict[str, Any]:
    file_name = str(params.get("file", "donnees_fictives.csv"))
    lines = random.randint(100, 20_000)
    return {
        "file": file_name,
        "lines_processed": lines,
        "invalid_lines": random.randint(0, lines // 100),
        "size_kb": random.randint(10, 8_000),
        "checksum_sha256": hashlib.sha256(f"{file_name}-{lines}".encode()).hexdigest()[:16],
    }


def send_notification(name: str, params: dict[str, Any]) -> dict[str, Any]:
    channel = str(params.get("channel", "email"))
    return {
        "channel": channel,
        "recipient": params.get("recipient", f"utilisateur-{random.randint(1, 999):03d}@exemple.test"),
        "message_id": hashlib.md5(f"{name}{time.time()}".encode()).hexdigest()[:12],
        "delivered": True,
    }


def legacy(name: str, params: dict[str, Any]) -> dict[str, Any]:
    return {"message": f"Tâche « {name} » traitée"}


HANDLERS: dict[str, Callable[[str, dict[str, Any]], dict[str, Any]]] = {
    "GENERATE_REPORT": generate_report,
    "PROCESS_FILE": process_file,
    "SEND_NOTIFICATION": send_notification,
    "LEGACY": legacy,
}


def execute(task_type: str, task_name: str, params: dict[str, Any], attempt: int = 1,
            sleep: Callable[[float], None] = time.sleep) -> dict[str, Any]:
    """Exécute le traitement simulé et retourne son résultat (ou lève une exception)."""
    handler = HANDLERS.get(task_type)
    if handler is None:
        raise ValueError(f"Type de tâche inconnu : {task_type}")
    duration = _duration(task_type, params)
    # La moitié du temps avant le point d'échec éventuel, l'autre moitié après
    sleep(duration / 2)
    _maybe_fail(task_name, params, attempt)
    sleep(duration / 2)
    result = handler(task_name, params)
    result["duration_s"] = round(duration, 2)
    return result
