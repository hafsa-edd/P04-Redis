# Modèle de données Redis

## 1. Clés

| Clé | Type | Écrite par | Lue par |
|---|---|---|---|
| `tasks` | Stream | API (XADD), worker (ré-essai) | workers (XREADGROUP) |
| `task_group` | Consumer Group sur `tasks` | `XGROUP CREATE` (API, worker, init) | workers, monitoring |
| `task:{task_id}` | Hash | API, workers | API |
| `tasks:index` | Sorted Set (score = création ms) | API | API (liste) |
| `tasks:status:{PENDING\|PROCESSING\|COMPLETED\|FAILED}` | Sorted Set | API, workers | API (filtre, stats) |
| `events:task:{task_id}` | Stream (MAXLEN ~200) | API, workers | API (historique) |
| `events:global` | Stream (MAXLEN ~1000) | API, workers | API (activité récente) |
| `lock:task:{task_id}` | String + TTL | workers, API (suppression) | workers, recovery |
| `worker:{name}` | Hash + TTL | worker (heartbeat) | monitoring |
| `workers` | Set | worker | monitoring |
| `stats:timeline` | Hash `"AAAA-MM-JJTHH:MM\|STATUT" → n` | workers | dashboard |
| `simulation:{id}` | Hash | API | API |
| `simulation:{id}:tasks` | Set | API | API |
| `simulations:index` | Sorted Set | API | API |

## 2. Message du Stream `tasks`

```
XADD tasks * task_id 6ef3046e-… task "Rapport critique" task_type GENERATE_REPORT
             created_at 2026-12-15T15:17:15.657+00:00 params {"duration": 2}
```

Champs : `task_id` (UUID), `task` (nom), `task_type`, `created_at` (ISO 8601 UTC), `params` (JSON), et éventuellement `attempt` (ré-essai automatique) ou `retry` (relance manuelle).

L'ID du message (`1797347835683-0`) est généré par Redis : `<timestamp ms>-<séquence>`. Il est distinct du `task_id`, car une même tâche peut être publiée plusieurs fois (ré-essais).

## 3. Hash `task:{task_id}`

| Champ | Exemple | Remarque |
|---|---|---|
| `task_id` | `6ef3046e-6cb3-…` | UUID v4 |
| `task` | `Rapport critique` | |
| `task_type` | `GENERATE_REPORT` | `PROCESS_FILE`, `SEND_NOTIFICATION` (`LEGACY` pour les anciennes tâches) |
| `status` | `COMPLETED` | `PENDING`, `PROCESSING`, `COMPLETED`, `FAILED` |
| `params` | `{"duration": 2}` | JSON |
| `created_at` / `created_ts` | ISO / ms | `created_ts` sert de score dans les ZSET |
| `started_at`, `completed_at` | ISO | |
| `result` | `{"report_file": …}` | JSON |
| `error` | `SimulatedError: …` | dernière erreur |
| `attempts` | `2` | HINCRBY à chaque prise en charge |
| `manual_retries` | `0` | relances via l'API |
| `worker_id` | `worker-rescue` | dernier worker |
| `stream_id` | `1797347835683-0` | message **courant** (idempotence, XDEL) |
| `simulation_id` | `7c9c7fda5429` | si la tâche provient d'une simulation |

## 4. Consumer Group, ACK, PEL

```
XGROUP CREATE tasks task_group 0 MKSTREAM
XREADGROUP GROUP task_group worker-1 COUNT 1 BLOCK 2000 STREAMS tasks >
XACK tasks task_group 1797347835683-0
```

- `>` = messages jamais livrés au groupe ; chaque message est livré à **un** consommateur.
- Un message livré entre dans la **PEL** avec : consommateur, heure de livraison, compteur de livraisons.
- `XACK` le retire de la PEL. Le worker n'acquitte **qu'après** avoir écrit le résultat dans le Hash.
- `XREADGROUP … STREAMS tasks 0` relit la PEL **du consommateur** (reprise après redémarrage sous le même nom).

## 5. XPENDING et XCLAIM

```
XPENDING tasks task_group                         # résumé
XPENDING tasks task_group IDLE 20000 - + 10       # messages inactifs > 20 s
XCLAIM tasks task_group worker-2 20000 1797347835683-0
```

`XCLAIM` ne transfère le message que s'il est **encore** inactif depuis `min-idle-time` ; il remet l'inactivité à 0 et incrémente le compteur de livraisons. Deux workers ne peuvent donc pas récupérer le même message en même temps. Avant de réclamer, on vérifie qu'aucun verrou `lock:task:{id}` n'est actif : si c'est le cas, un worker vivant mais lent traite encore la tâche.

## 6. Choix de modélisation

- **Stream plutôt que List** : les messages ne disparaissent pas à la lecture ; on obtient l'acquittement, la PEL, la répartition entre workers et la relecture (XRANGE). C'est indispensable pour la reprise après crash.
- **Hash séparé du Stream** : le Stream est la *file*, le Hash est l'*état*. On peut mettre à jour le statut sans réécrire le message, et retrouver une tâche en O(1) par son ID.
- **ZSET par statut** : `ZCARD` donne les statistiques en O(1), et `ZREVRANGE start stop` pagine par date sans `KEYS`/`SCAN`. Le changement de statut met à jour ces index **dans la même transaction** que le Hash.
- **Historique en Stream** : append-only, horodaté, ordonné, plafonné (`MAXLEN ~`), ce qui convient bien à un journal d'événements.
- **TTL** pour l'éphémère : verrous et heartbeats disparaissent seuls si un worker meurt.
- **Limite connue** : la recherche textuelle parcourt l'index côté Python (acceptable pour quelques milliers de tâches ; RediSearch serait la solution à grande échelle).

## 7. Commandes à présenter (redis-cli)

```bash
redis-cli XLEN tasks
redis-cli XRANGE tasks - + COUNT 3
redis-cli XINFO GROUPS tasks
redis-cli XINFO CONSUMERS tasks task_group
redis-cli XPENDING tasks task_group
redis-cli XPENDING tasks task_group - + 10
redis-cli ZCARD tasks:status:COMPLETED
redis-cli ZREVRANGE tasks:index 0 4
redis-cli HGETALL task:<task_id>
redis-cli XRANGE events:task:<task_id> - +
redis-cli KEYS 'worker:*' ; redis-cli TTL worker:worker-1
redis-cli XREVRANGE events:global + - COUNT 5
```
