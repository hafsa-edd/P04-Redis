"""Supprime les données du projet dans Redis (tâches, stream, historique, stats).

⚠ Destructif : demande une confirmation. Seules les clés du projet sont
supprimées (pas de FLUSHDB). Le stream et le groupe sont recréés vides.

Usage : python scripts/reset_demo.py            (demande confirmation)
        python scripts/reset_demo.py --yes
"""
import argparse

import _common  # noqa: F401

from app.redis_config import ensure_group, get_redis, get_settings

PATTERNS = ["task:*", "tasks:*", "events:*", "lock:task:*", "worker:*", "workers",
            "stats:*", "simulation:*", "simulations:*"]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--yes", action="store_true", help="ne pas demander de confirmation")
    a = ap.parse_args()
    r, s = get_redis(), get_settings()
    keys = {s.stream_name} if r.exists(s.stream_name) else set()
    for pat in PATTERNS:
        keys.update(r.scan_iter(pat, count=500))
    print(f"Base Redis {s.redis_db} : {len(keys)} clé(s) du projet à supprimer.")
    if not keys:
        return
    if not a.yes and input("Confirmer la suppression ? (oui/non) ").strip().lower() != "oui":
        print("Annulé.")
        return
    keys = list(keys)
    for i in range(0, len(keys), 500):
        r.delete(*keys[i:i + 500])
    ensure_group(r)
    print("Données supprimées ; stream et groupe recréés vides.")


if __name__ == "__main__":
    main()
