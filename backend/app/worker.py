"""Worker Python indépendant de FastAPI.

Lancement :  python -m app.worker --name worker-1     (depuis le dossier backend/)

Cycle : XREADGROUP -> verrou -> PROCESSING -> traitement -> HSET résultat
        -> COMPLETED/FAILED -> XACK (uniquement après l'enregistrement du résultat).
Toutes les RECOVERY_INTERVAL_S secondes : XPENDING + XCLAIM des messages abandonnés.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import socket
import sys
import time
from typing import Any, Optional

import redis

from . import simulator
from .models import TaskStatus
from .recovery import claim_abandoned
from .redis_config import (
    WORKERS_SET,
    ensure_group,
    get_redis,
    get_settings,
    task_key,
    worker_key,
)
from .task_manager import (
    TERMINAL,
    acquire_lock,
    now_iso,
    publish_message,
    release_lock,
    update_status,
)

log = logging.getLogger("worker")


class Worker:
    def __init__(
        self,
        name: Optional[str] = None,
        r: Optional[redis.Redis] = None,
        crash_after_start: bool = False,
        block_ms: int = 2000,
        sleep=time.sleep,
    ) -> None:
        self.settings = get_settings()
        self.r = r or get_redis()
        self.name = name or f"worker-{socket.gethostname()}-{os.getpid()}"
        self.crash_after_start = crash_after_start
        self.block_ms = block_ms
        self.sleep = sleep
        self.running = False
        self.processed = 0
        self.failed = 0
        self.recovered = 0
        self.current_task: Optional[str] = None
        self.started_at = now_iso()
        self._last_recovery = 0.0

    # ------------------------------------------------------------------ infra
    def setup(self) -> None:
        if ensure_group(self.r):
            log.info("Groupe '%s' créé sur le stream '%s'", self.settings.group_name,
                     self.settings.stream_name)
        self.r.sadd(WORKERS_SET, self.name)
        self.heartbeat("idle")

    def heartbeat(self, state: str) -> None:
        """Hash worker:{name} avec TTL : disparaît si le worker meurt."""
        key = worker_key(self.name)
        p = self.r.pipeline(transaction=False)
        p.hset(key, mapping={
            "name": self.name,
            "state": state,
            "current_task": self.current_task or "",
            "processed": self.processed,
            "failed": self.failed,
            "recovered": self.recovered,
            "pid": os.getpid(),
            "host": socket.gethostname(),
            "started_at": self.started_at,
            "last_seen": now_iso(),
        })
        p.expire(key, self.settings.heartbeat_ttl_s)
        p.execute()

    def ack(self, message_id: str) -> None:
        self.r.xack(self.settings.stream_name, self.settings.group_name, message_id)

    # ------------------------------------------------------------- traitement
    def process_message(self, message_id: str, fields: Optional[dict[str, str]],
                        recovered: bool = False) -> str:
        """Traite un message. Retourne l'issue (pour les logs et les tests)."""
        if fields is None:  # message supprimé du stream (XDEL) mais resté en PEL
            self.ack(message_id)
            return "acked_deleted"

        task_id = fields.get("task_id") or message_id  # compat. anciennes tâches
        key = task_key(task_id)
        data = self.r.hgetall(key)

        # --- Idempotence -------------------------------------------------
        if not data:
            log.info("Tâche %s introuvable (supprimée) : message %s acquitté", task_id, message_id)
            self.ack(message_id)
            return "skipped_missing"
        if data.get("status") in TERMINAL:
            log.info("Tâche %s déjà %s : doublon acquitté sans retraitement", task_id, data["status"])
            self.ack(message_id)
            return "skipped_done"
        if data.get("stream_id") and data["stream_id"] != message_id:
            log.info("Message %s obsolète pour la tâche %s (message courant %s) : acquitté",
                     message_id, task_id, data["stream_id"])
            self.ack(message_id)
            return "skipped_stale"

        params = json.loads(data.get("params") or fields.get("params") or "{}")
        duration = simulator._duration(data.get("task_type", ""), params)
        lock_ttl = max(self.settings.lock_ttl_ms, int(duration * 1000) + 5000)
        if not acquire_lock(self.r, task_id, self.name, lock_ttl):
            log.warning("Tâche %s verrouillée par un autre worker : ignorée pour l'instant", task_id)
            return "locked"

        self.current_task = task_id
        try:
            attempts = self.r.hincrby(key, "attempts", 1)
            msg = (f"Reprise par {self.name} après XCLAIM (tentative {attempts})" if recovered
                   else f"Traitement démarré par {self.name} (tentative {attempts})")
            update_status(self.r, task_id, TaskStatus.PROCESSING.value, msg,
                          fields={"started_at": now_iso(), "worker_id": self.name},
                          worker_id=self.name)
            self.heartbeat("busy")
            log.info("▶ %s [%s] « %s » (tentative %d)%s", task_id[:8], data.get("task_type"),
                     data.get("task"), attempts, " [récupérée]" if recovered else "")

            if self.crash_after_start:
                # Simulation d'un arrêt brutal (kill -9) AVANT XACK
                log.error("💥 Crash simulé de %s pendant le traitement de %s (pas de XACK)",
                          self.name, task_id)
                self.sleep(min(duration / 2, 1))
                os._exit(1)

            try:
                result = simulator.execute(data.get("task_type", "LEGACY"), data.get("task", ""),
                                           params, attempts, sleep=self.sleep)
            except Exception as exc:  # échec du traitement métier
                return self._handle_failure(message_id, task_id, data, attempts, exc)

            # Résultat enregistré PUIS acquittement
            update_status(self.r, task_id, TaskStatus.COMPLETED.value,
                          f"Traitement terminé avec succès par {self.name}",
                          fields={"result": result, "completed_at": now_iso(),
                                  "worker_id": self.name},
                          remove_fields=["error"], worker_id=self.name)
            self.ack(message_id)
            self.processed += 1
            if recovered:
                self.recovered += 1
            log.info("✔ %s terminée", task_id[:8])
            return "completed"
        finally:
            release_lock(self.r, task_id, self.name)
            self.current_task = None
            self.heartbeat("idle")

    def _handle_failure(self, message_id: str, task_id: str, data: dict[str, str],
                        attempts: int, exc: Exception) -> str:
        error = f"{type(exc).__name__}: {exc}"
        if attempts < self.settings.max_attempts:
            # Nouvelle tentative : statut PENDING + nouveau message + stream_id
            # dans UNE transaction (un autre worker peut lire le message tout de
            # suite : il doit déjà voir le bon stream_id), puis XACK de l'ancien.
            # Le verrou est libéré avant la publication : sinon le worker qui
            # reçoit la nouvelle tentative la trouverait verrouillée et elle
            # attendrait la récupération (XCLAIM) pour être traitée.
            release_lock(self.r, task_id, self.name)
            p = self.r.pipeline(transaction=True)
            update_status(self.r, task_id, TaskStatus.PENDING.value,
                          f"Échec de la tentative {attempts}/{self.settings.max_attempts} "
                          f"({error}) : nouvelle tentative programmée",
                          fields={"error": error}, worker_id=self.name, pipe=p)
            publish_message(p, task_id, {
                "task_id": task_id,
                "task": data.get("task", ""),
                "task_type": data.get("task_type", ""),
                "created_at": data.get("created_at", ""),
                "params": data.get("params", "{}"),
                "attempt": attempts + 1,
            })
            p.execute()
            self.ack(message_id)
            log.warning("↻ %s échec tentative %d : %s", task_id[:8], attempts, error)
            return "requeued"

        update_status(self.r, task_id, TaskStatus.FAILED.value,
                      f"Échec définitif après {attempts} tentative(s) : {error}",
                      fields={"error": error, "completed_at": now_iso(), "worker_id": self.name},
                      worker_id=self.name)
        self.ack(message_id)
        self.failed += 1
        log.error("✖ %s FAILED : %s", task_id[:8], error)
        return "failed"

    def fail_poison(self, message_id: str, fields: dict[str, str], deliveries: int) -> None:
        """Message livré trop de fois (crashs répétés) : FAILED + XACK."""
        task_id = fields.get("task_id") or message_id
        if self.r.exists(task_key(task_id)) and \
                self.r.hget(task_key(task_id), "status") not in TERMINAL:
            update_status(self.r, task_id, TaskStatus.FAILED.value,
                          f"Message livré {deliveries} fois sans succès : abandon",
                          fields={"error": f"Nombre maximal de livraisons atteint ({deliveries})",
                                  "completed_at": now_iso()},
                          worker_id=self.name)
            self.failed += 1
        self.ack(message_id)

    # -------------------------------------------------------------- boucles
    def recover(self, min_idle_ms: Optional[int] = None) -> list[str]:
        """Récupère et retraite les messages abandonnés dans la PEL."""
        outcomes = []
        for item in claim_abandoned(self.r, self.name, min_idle_ms):
            if item["fields"] is not None and item["delivery_count"] > self.settings.max_deliveries:
                self.fail_poison(item["message_id"], item["fields"], item["delivery_count"])
                outcomes.append("poison")
                continue
            outcomes.append(self.process_message(item["message_id"], item["fields"], recovered=True))
        return outcomes

    def read_once(self, stream_id: str = ">", count: int = 1, block: Optional[int] = None) -> list[str]:
        """XREADGROUP GROUP g c COUNT n BLOCK ms STREAMS tasks >"""
        resp = self.r.xreadgroup(self.settings.group_name, self.name,
                                 {self.settings.stream_name: stream_id},
                                 count=count, block=self.block_ms if block is None else block)
        outcomes = []
        for _stream, messages in resp or []:
            for message_id, fields in messages:
                outcomes.append(self.process_message(message_id, fields or None))
        return outcomes

    _stopping = False

    def stop(self, *_args: Any) -> None:
        if not self._stopping:
            log.info("Arrêt demandé : fin du traitement en cours puis sortie…")
        self._stopping = True
        self.running = False

    def run(self) -> None:
        signal.signal(signal.SIGINT, self.stop)
        signal.signal(signal.SIGTERM, self.stop)
        self.setup()
        self.running = True
        log.info("Worker %s démarré (stream=%s, groupe=%s, max_tentatives=%d, claim_idle=%dms)",
                 self.name, self.settings.stream_name, self.settings.group_name,
                 self.settings.max_attempts, self.settings.claim_idle_ms)

        # 1) Messages déjà attribués à ce consommateur (redémarrage avec le même nom)
        while self.running:
            resp = self.r.xreadgroup(self.settings.group_name, self.name,
                                     {self.settings.stream_name: "0"}, count=10)
            msgs = resp[0][1] if resp else []
            if not msgs:
                break
            log.info("%d message(s) de ma PEL à reprendre", len(msgs))
            for mid, fields in msgs:
                self.process_message(mid, fields or None, recovered=True)

        # 2) Boucle principale
        while self.running:
            try:
                if time.time() - self._last_recovery >= self.settings.recovery_interval_s:
                    self._last_recovery = time.time()
                    self.recover()
                self.read_once()
                self.heartbeat("idle")
            except redis.ConnectionError as exc:
                log.error("Connexion Redis perdue (%s) : nouvel essai dans 3 s", exc)
                time.sleep(3)
            except Exception:
                log.exception("Erreur inattendue dans la boucle du worker")
                time.sleep(1)

        try:
            self.r.delete(worker_key(self.name))
        except redis.RedisError:
            pass
        log.info("Worker %s arrêté proprement (%d terminée(s), %d échouée(s), %d récupérée(s))",
                 self.name, self.processed, self.failed, self.recovered)


def main(argv: Optional[list[str]] = None) -> None:
    parser = argparse.ArgumentParser(description="Worker de traitement des tâches (Redis Streams)")
    parser.add_argument("--name", help="Nom du consommateur dans le groupe (ex. worker-1)")
    parser.add_argument("--crash-after-start", action="store_true",
                        help="Démo : simule un crash brutal pendant la 1re tâche (avant XACK)")
    parser.add_argument("--claim-idle-ms", type=int,
                        help="Inactivité minimale avant XCLAIM (défaut : CLAIM_IDLE_MS)")
    parser.add_argument("--verbose", "-v", action="store_true")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)-7s [%(name)s] %(message)s",
        datefmt="%H:%M:%S",
        stream=sys.stdout,
    )
    if args.claim_idle_ms is not None:
        get_settings().claim_idle_ms = args.claim_idle_ms
    Worker(name=args.name, crash_after_start=args.crash_after_start).run()


if __name__ == "__main__":
    main()
