"""Génère N tâches fictives (100 par défaut) via l'API REST puis suit leur traitement.

Usage :
  python scripts/generate_tasks.py                 # 100 tâches, ~5 % d'échecs voulus
  python scripts/generate_tasks.py --count 150 --failure-rate 0.1
  python scripts/generate_tasks.py --no-wait       # créer sans attendre la fin

Prérequis : API lancée (uvicorn) et au moins un worker démarré.
Toutes les valeurs affichées sont lues depuis l'API, donc depuis Redis.
"""
import argparse
import json
import sys
import time
import urllib.error
import urllib.request


def call(base, method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(base + path, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read())


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--api", default="http://localhost:8000")
    ap.add_argument("--count", type=int, default=100)
    ap.add_argument("--failure-rate", type=float, default=0.05)
    ap.add_argument("--transient-rate", type=float, default=0.05)
    ap.add_argument("--max-duration", type=float, default=1.0)
    ap.add_argument("--timeout", type=int, default=600)
    ap.add_argument("--no-wait", action="store_true")
    a = ap.parse_args()

    try:
        call(a.api, "GET", "/health")
    except (urllib.error.URLError, OSError) as exc:
        sys.exit(f"API injoignable sur {a.api} : {exc}")

    t0 = time.time()
    sim = call(a.api, "POST", "/simulations", {
        "count": a.count, "failure_rate": a.failure_rate,
        "transient_failure_rate": a.transient_rate, "max_duration": a.max_duration,
    })
    sid = sim["simulation_id"]
    print(f"Simulation {sid} : {sim['total']} tâches publiées dans le stream "
          f"({sim['planned_failures']} échecs définitifs programmés)")
    for t, v in sim["by_type"].items():
        print(f"  - {t:<18} {v['total']}")
    if a.no_wait:
        return

    while True:
        sim = call(a.api, "GET", f"/simulations/{sid}")
        c = sim["counts"]
        bar = "#" * int(sim["progress"] // 4)
        print(f"\r[{bar:<25}] {sim['progress']:5.1f}%  PENDING={c['PENDING']:<3} "
              f"PROCESSING={c['PROCESSING']:<2} COMPLETED={c['COMPLETED']:<3} FAILED={c['FAILED']:<3}",
              end="", flush=True)
        if sim["done"]:
            break
        if time.time() - t0 > a.timeout:
            print("\nDélai dépassé : les workers sont-ils démarrés ?")
            break
        time.sleep(1)

    print("\n\n===== RÉSUMÉ (données lues dans Redis) =====")
    print(f"Tâches            : {sim['total']}")
    print(f"Terminées (OK)    : {sim['counts']['COMPLETED']}")
    print(f"Échouées          : {sim['counts']['FAILED']}")
    print(f"Avec ré-essai(s)  : {sim['retried_tasks']}")
    print(f"Taux de réussite  : {sim['success_rate']} %")
    print(f"Durée totale      : {time.time() - t0:.1f} s")
    for t, v in sim["by_type"].items():
        print(f"  {t:<18} total={v['total']:<3} ok={v['COMPLETED']:<3} échecs={v['FAILED']}")
    if sim["failed_tasks"]:
        print("\nTâches en échec :")
        for f in sim["failed_tasks"]:
            print(f"  - {f['task']:<45} {f['attempts']} tentative(s) : {f['error']}")
    mon = call(a.api, "GET", "/monitoring")
    print(f"\nMessages en attente d'ACK (XPENDING) : {mon['pending']['pending']}")


if __name__ == "__main__":
    main()
