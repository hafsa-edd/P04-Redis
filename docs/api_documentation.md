# Documentation de l'API

Base : `http://localhost:8000` · Swagger interactif : `/docs` · OpenAPI : `/openapi.json`

Format d'erreur : `{"detail": "message"}` (422 : liste des erreurs de validation Pydantic).

| Code | Signification |
|---|---|
| 200 | OK |
| 201 | Ressource créée |
| 404 | Tâche ou simulation introuvable |
| 409 | Action interdite dans l'état actuel (relance d'une tâche non FAILED, suppression d'une tâche PROCESSING) |
| 422 | Données invalides |
| 503 | Redis indisponible |

## Service

### GET /
```json
{"message": "Bienvenue dans P04 Redis — …", "status": "ok", "redis": "up", "docs": "/docs"}
```

### GET /health
```json
{"api": "up", "time": "2026-12-15T15:21:17Z", "redis": {"status": "up", "version": "7.0.15"}, "status": "ok"}
```
503 avec `"redis": {"status": "down", "error": "…"}` si Redis ne répond pas.

## Tâches

### POST /tasks → 201
```json
{"task": "Rapport mensuel des ventes", "task_type": "GENERATE_REPORT",
 "params": {"duration": 2, "format": "pdf"}}
```
- `task` : 1 à 200 caractères (obligatoire)
- `task_type` : `GENERATE_REPORT` | `PROCESS_FILE` | `SEND_NOTIFICATION` (défaut `GENERATE_REPORT`)
- `params` (facultatif, ≤ 20 clés) : `duration` (0-30 s), `simulate_failure` (bool), `fail_probability` (0-1), plus des clés libres (`format`, `file`, `channel`…)

Réponse : `{"task_id": "uuid", "status": "PENDING", "stream_id": "1797…-0"}`

### POST /tasks/bulk → 201
`{"tasks": [ {TaskCreate}, … ]}` (1 à 500) → `{"count": 3, "task_ids": [...]}`

### GET /tasks
Paramètres : `status` (PENDING|PROCESSING|COMPLETED|FAILED), `page` (≥1), `page_size` (1-100, défaut 20), `search` (nom ou ID).
```json
{"items": [Task, …], "total": 102, "page": 1, "page_size": 20, "pages": 6}
```

### GET /tasks/stats
```json
{"total": 102, "PENDING": 0, "PROCESSING": 0, "COMPLETED": 97, "FAILED": 5, "success_rate": 95.1}
```

### GET /tasks/{task_id}
```json
{"task_id": "…", "task": "…", "task_type": "GENERATE_REPORT", "status": "COMPLETED",
 "params": {"duration": 2}, "created_at": "…", "started_at": "…", "completed_at": "…",
 "result": {"report_file": "reports/….pdf", "pages": 6}, "error": null,
 "attempts": 2, "manual_retries": 0, "worker_id": "worker-rescue",
 "stream_id": "1797347835683-0", "simulation_id": null}
```

### GET /tasks/{task_id}/events
```json
[{"event_id": "…", "timestamp": "…", "status": "PENDING", "message": "Tâche créée et publiée dans le stream", "worker_id": null, "task_id": "…"},
 {"status": "PROCESSING", "message": "Traitement démarré par worker-crash (tentative 1)", …},
 {"status": "PROCESSING", "message": "Reprise par worker-rescue après XCLAIM (tentative 2)", …},
 {"status": "COMPLETED", "message": "Traitement terminé avec succès par worker-rescue", …}]
```

### POST /tasks/{task_id}/retry
Seulement si `status = FAILED` et `manual_retries < MAX_MANUAL_RETRIES` (sinon 409). Remet la tâche en PENDING, réinitialise `attempts`, publie un nouveau message. Protégé par `WATCH/MULTI/EXEC`.

### DELETE /tasks/{task_id}
409 si la tâche est `PROCESSING` ou verrouillée par un worker. Supprime le Hash, l'historique, les index et le message (XDEL).

## Suivi

- `GET /events/recent?limit=20` : dernières activités (XREVRANGE `events:global`)
- `GET /stats/timeline?minutes=30` : `[{"minute": "2026-12-15T15:16", "COMPLETED": 40, "FAILED": 2}, …]`
- `GET /monitoring` : `stats`, `stream` (XINFO STREAM), `groups` (XINFO GROUPS), `consumers` (XINFO CONSUMERS), `pending` et `pending_messages` (XPENDING), `workers` (heartbeats), `redis` (INFO), `config`

## Simulation

- `POST /simulations` → 201 : `{"count": 100, "failure_rate": 0.05, "transient_failure_rate": 0.05, "max_duration": 1.0}`
- `GET /simulations/{id}` : `total, finished, progress, done, counts, by_type, retried_tasks, success_rate, failed_tasks[]`
- `GET /simulations` : dernières simulations

## Postman

Importer [`postman_collection.json`](postman_collection.json). Les requêtes enregistrent `taskId` automatiquement (scripts de test) et vérifient les codes de retour. Ordre conseillé : dossier par dossier.
