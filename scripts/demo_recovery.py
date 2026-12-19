"""Démonstration automatique de la reprise après erreur (XPENDING + XCLAIM).

1. crée une tâche ; 2. lance worker-crash qui meurt pendant le traitement (avant XACK) ;
3. montre la PEL (XPENDING) ; 4. lance worker-rescue qui la récupère (XCLAIM),
la termine et l'acquitte ; 5. affiche l'historique.

Usage : python scripts/demo_recovery.py
"""
import json
import os
import subprocess
import sys
import time

import _common
from _common import BACKEND

from app.models import TaskCreate
from app.producer import create_task
from app.recovery import pending_details
from app.redis_config import get_redis
from app.task_manager import get_events, get_task


def step(n, msg):
    print(f"\n\033[1m{n}. {msg}\033[0m")


def main() -> None:
    r = get_redis()
    env = {**os.environ, "CLAIM_IDLE_MS": "3000", "LOCK_TTL_MS": "3000", "RECOVERY_INTERVAL_S": "1"}

    step(1, "Le client crée une tâche")
    tid, sid = create_task(r, TaskCreate(task="Rapport critique (démo reprise)",
                                         task_type="GENERATE_REPORT", params={"duration": 2}))
    print(f"   task_id={tid}  message={sid}  statut={get_task(r, tid)['status']}")

    step(2, "worker-crash commence le traitement puis s'arrête brutalement (avant XACK)")
    out = subprocess.run([sys.executable, "-m", "app.worker", "--name", "worker-crash",
                          "--crash-after-start"], cwd=BACKEND, env=env,
                         capture_output=True, text=True, timeout=60)
    print("   " + "\n   ".join(out.stdout.strip().splitlines()[-2:]))
    print(f"   code de sortie={out.returncode}  statut={get_task(r, tid)['status']}")

    step(3, "Le message reste dans la Pending Entries List (XPENDING)")
    for p in pending_details(r):
        print(f"   {json.dumps(p)}")

    step(4, "worker-rescue détecte le message abandonné (idle > 3 s), le récupère avec XCLAIM")
    rescue = subprocess.Popen([sys.executable, "-m", "app.worker", "--name", "worker-rescue"],
                              cwd=BACKEND, env=env, stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT, text=True)
    deadline = time.time() + 40
    while time.time() < deadline and get_task(r, tid)["status"] != "COMPLETED":
        time.sleep(0.5)
    rescue.terminate()
    logs = rescue.communicate(timeout=15)[0]
    print("   " + "\n   ".join(l for l in logs.splitlines() if tid[:8] in l or "XCLAIM" in l))

    step(5, "Résultat final (lu dans Redis)")
    t = get_task(r, tid)
    print(f"   statut={t['status']}  worker={t['worker_id']}  tentatives={t['attempts']}")
    print(f"   résultat={json.dumps(t['result'], ensure_ascii=False)}")
    print(f"   messages encore en attente d'ACK : {len(pending_details(r))}")
    print("   Historique :")
    for e in get_events(r, tid):
        print(f"     {e['timestamp']}  {e['status']:<10} {e['message']}")
    sys.exit(0 if t["status"] == "COMPLETED" else 1)


if __name__ == "__main__":
    main()
