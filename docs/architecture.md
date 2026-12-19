# Architecture technique

## Vue d'ensemble

```mermaid
flowchart TB
  subgraph Client
    UI[React + Vite<br/>Dashboard · Tâches · Création · Détails · Simulation · Monitoring]
    PM[Postman / curl]
  end
  subgraph API[FastAPI - backend/app/main.py]
    V[Validation Pydantic<br/>models.py]
    P[producer.py<br/>HSET + ZADD + XADD]
    TM[task_manager.py<br/>lecture, stats, relance, suppression]
    MON[/monitoring<br/>XINFO + XPENDING/]
  end
  subgraph Redis
    ST[[Stream tasks]]
    GR{{Group task_group + PEL}}
    HS[(task:id Hashes)]
    IX[(ZSET index/statuts)]
    EV[[events:* Streams]]
    LK[(lock:task:id TTL)]
    WK[(worker:name TTL)]
  end
  subgraph Workers[Processus Python indépendants - worker.py]
    W1[worker-1]
    W2[worker-2]
    REC[recovery.py<br/>XPENDING + XCLAIM]
    SIM[simulator.py<br/>traitements simulés]
  end
  UI --> V
  PM --> V
  V --> P --> ST
  P --> HS
  TM --> HS
  TM --> IX
  MON --> GR
  ST --> GR
  GR -- XREADGROUP --> W1
  GR -- XREADGROUP --> W2
  W1 --> SIM
  W1 -- HSET statut/résultat --> HS
  W1 -- XACK --> GR
  W2 --> REC -- XCLAIM --> GR
  W1 -.-> LK
  W1 -.-> WK
```

## Composants

| Module | Responsabilité |
|---|---|
| `redis_config.py` | Variables d'environnement, client Redis (pool, timeouts, health check), noms des clés, création du groupe |
| `models.py` | Schémas Pydantic : `TaskCreate`, `TaskBulkCreate`, `Task`, `TaskStats`, `SimulationRequest`… |
| `producer.py` | Publication atomique (MULTI/EXEC) : Hash de suivi, index, événement, message XADD |
| `task_manager.py` | Changements de statut (transaction), lecture, pagination, statistiques, historique, relance (WATCH), suppression (verrou) |
| `worker.py` | Boucle XREADGROUP, verrou, exécution, enregistrement, XACK, ré-essais, heartbeat, arrêt propre (SIGINT/SIGTERM) |
| `recovery.py` | XPENDING (résumé et détail) et XCLAIM des messages abandonnés |
| `simulator.py` | Traitements simulés : `GENERATE_REPORT`, `PROCESS_FILE`, `SEND_NOTIFICATION` (durée, échecs volontaires) |
| `simulation.py` | Génération de N tâches et agrégation de leurs statuts |

## Déroulement d'un traitement (worker)

```mermaid
flowchart TD
  A[XREADGROUP >] --> B{Hash task:id existe ?}
  B -- non --> ACK1[XACK - tâche supprimée]
  B -- oui --> C{statut COMPLETED/FAILED ?}
  C -- oui --> ACK2[XACK - doublon]
  C -- non --> D{stream_id = ce message ?}
  D -- non --> ACK3[XACK - message obsolète]
  D -- oui --> E{SET lock NX PX}
  E -- échec --> F[ignorer, reste en PEL]
  E -- ok --> G[HINCRBY attempts, statut PROCESSING]
  G --> H[exécution simulée]
  H -- succès --> I[HSET résultat, statut COMPLETED] --> ACK4[XACK]
  H -- erreur, tentative < max --> J[XADD nouveau message, statut PENDING] --> ACK5[XACK ancien]
  H -- erreur, tentative = max --> K[statut FAILED + erreur] --> ACK6[XACK]
  ACK4 & ACK5 & ACK6 --> L[libérer le verrou - Lua]
```

Toutes les `RECOVERY_INTERVAL_S` secondes, le worker exécute aussi `recover()` : XPENDING (IDLE ≥ `CLAIM_IDLE_MS`), puis XCLAIM, puis le même traitement. Au démarrage, il relit d'abord sa propre PEL (`XREADGROUP … STREAMS tasks 0`), ce qui couvre le redémarrage d'un worker sous le même nom.

## Paramètres (backend/.env)

| Variable | Défaut | Rôle |
|---|---|---|
| `MAX_ATTEMPTS` | 3 | Tentatives automatiques avant `FAILED` |
| `MAX_MANUAL_RETRIES` | 3 | Relances possibles via l'API |
| `MAX_DELIVERIES` | 5 | Livraisons max d'un message (message poison) |
| `CLAIM_IDLE_MS` | 20000 | Inactivité minimale avant XCLAIM |
| `LOCK_TTL_MS` | 15000 | TTL minimal du verrou (augmenté selon la durée de la tâche) |
| `RECOVERY_INTERVAL_S` | 10 | Fréquence de la recherche de messages abandonnés |
| `HEARTBEAT_TTL_S` | 15 | Durée de vie du heartbeat d'un worker |
