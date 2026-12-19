# P04-Redis : plateforme de gestion de tâches asynchrones

Projet universitaire du module **Bases de données NoSQL**. L'application reçoit des tâches longues, les place dans une file **Redis Streams**, les fait traiter en arrière-plan par des workers Python et permet de suivre leur avancement dans une interface web.

## Sommaire

1. [Présentation et objectifs](#1-présentation-et-objectifs)
2. [Fonctionnalités](#2-fonctionnalités)
3. [Technologies](#3-technologies)
4. [Architecture](#4-architecture)
5. [Structure des dossiers](#5-structure-des-dossiers)
6. [Structures Redis utilisées](#6-structures-redis-utilisées)
7. [Installation](#7-installation)
8. [Lancement](#8-lancement)
9. [Données fictives](#9-données-fictives)
10. [Récupération après panne](#10-récupération-après-panne)
11. [Tests](#11-tests)
12. [API REST](#12-api-rest)
13. [Limites connues](#13-limites-connues)
14. [Documentation complémentaire](#14-documentation-complémentaire)

## 1. Présentation et objectifs

Générer un rapport, traiter un fichier ou envoyer une notification peut prendre du temps. Exécutées directement dans l'application, ces opérations la ralentissent.

Objectifs du projet :

- accepter les demandes immédiatement et les mettre en file dans Redis ;
- les traiter en arrière-plan avec un ou plusieurs workers ;
- suivre l'état et l'historique de chaque tâche ;
- gérer les échecs et **reprendre les tâches interrompues** par la panne d'un worker.

Les traitements sont **simulés** (durée, résultats et échecs fictifs) : aucun service externe n'est appelé. La file, le suivi et la reprise sont réels.

## 2. Fonctionnalités

- **Création** d'une tâche, ou de 1 à 500 tâches en une seule transaction.
- **Trois types** : `GENERATE_REPORT`, `PROCESS_FILE`, `SEND_NOTIFICATION`.
- **Liste** paginée, avec filtre par statut et recherche par nom ou identifiant.
- **Détails** d'une tâche : résultat, erreur, nombre de tentatives, historique.
- **Nouvelles tentatives automatiques** (3 au total par défaut), puis **relance manuelle** des tâches échouées.
- **Suppression**, refusée si la tâche est en cours de traitement.
- **Répartition** des tâches entre plusieurs workers.
- **Reprise** des tâches abandonnées par un worker en panne.
- **Simulation** de 100 tâches fictives (par défaut), avec suivi de la progression.
- **Tableau de bord et monitoring** : statistiques, stream, groupe, workers et état de Redis.

## 3. Technologies

| Rôle | Technologie |
|---|---|
| Base de données et file de messages | **Redis 7** |
| API REST | **Python 3.12**, **FastAPI**, Pydantic v2, Uvicorn |
| Client Redis | **redis-py** |
| Workers | Processus Python indépendants de l'API |
| Interface | **React 18**, **Vite 5**, React Router, lucide-react |
| Tests | **pytest** (38 tests), collection **Postman** |

## 4. Architecture

```mermaid
flowchart LR
    UI[Interface React<br/>Vite :5173] -- HTTP/JSON --> API[API REST FastAPI<br/>:8000]
    PM[Postman] -- HTTP/JSON --> API
    API -- "HSET / ZADD / XADD<br/>(MULTI/EXEC)" --> R[(Redis)]
    subgraph R[Redis]
      S[[Stream tasks]]
      G{{Consumer Group task_group}}
      H[(Hashes task:id)]
      E[[Streams events:*]]
    end
    W1[Worker 1] -- "XREADGROUP / XACK" --> G
    W2[Worker 2] -- "XPENDING / XCLAIM" --> G
    W1 -- "HSET résultat + statut" --> H
    W2 -- "HSET résultat + statut" --> H
    API -- "HGETALL / ZREVRANGE / XRANGE" --> H
```

- Le **frontend** communique uniquement avec l'API, en HTTP/JSON.
- Le **backend** valide les demandes, écrit les tâches dans Redis et lit leur état.
- **Redis** conserve toutes les données et transporte les messages.
- Les **workers** lisent la file, exécutent les tâches et enregistrent les résultats. Ils ne communiquent avec l'API que par Redis.

### Cycle de vie d'une tâche

```mermaid
stateDiagram-v2
    [*] --> PENDING : POST /tasks (XADD)
    PENDING --> PROCESSING : XREADGROUP + verrou
    PROCESSING --> COMPLETED : succès → HSET résultat → XACK
    PROCESSING --> PENDING : échec, tentative < 3 → XADD nouveau message + XACK
    PROCESSING --> FAILED : échec à la 3e tentative → XACK
    PROCESSING --> PROCESSING : worker mort → XPENDING + XCLAIM par un autre worker
    FAILED --> PENDING : POST /tasks/{id}/retry
    COMPLETED --> [*]
    FAILED --> [*] : DELETE
```

## 5. Structure des dossiers

```
P04-Redis/
├── backend/
│   ├── app/
│   │   ├── main.py          # API FastAPI (routes)
│   │   ├── redis_config.py  # configuration, connexion Redis, noms des clés
│   │   ├── models.py        # modèles Pydantic (validation)
│   │   ├── producer.py      # création et publication des tâches
│   │   ├── task_manager.py  # statuts, index, historique, relance, suppression
│   │   ├── worker.py        # worker : lecture, traitement, acquittement
│   │   ├── recovery.py      # reprise des messages abandonnés
│   │   ├── simulator.py     # traitements simulés
│   │   └── simulation.py    # génération de lots de tâches fictives
│   ├── tests/               # tests pytest
│   ├── requirements.txt     # dépendances Python
│   └── .env.example         # modèle de configuration
├── frontend/
│   ├── src/                 # pages, composants, hooks, client de l'API
│   ├── package.json         # dépendances Node.js (versions figées : package-lock.json)
│   ├── vite.config.js
│   └── .env.example         # URL de l'API
├── scripts/
│   ├── init_redis.py        # initialisation de Redis (non destructif)
│   ├── generate_tasks.py    # génération de données fictives
│   ├── demo_recovery.py     # démonstration panne puis reprise
│   ├── reset_demo.py        # suppression des données du projet
│   └── _common.py           # module partagé par les scripts
├── docs/                    # architecture, modèle Redis, API, collection Postman
├── PROJECT_EXPLAINED.md     # explication détaillée de Redis (en anglais)
└── README.md
```

## 6. Structures Redis utilisées

| Structure | Clés | Utilisation |
|---|---|---|
| **Stream** | `tasks` | File des tâches à traiter |
| **Stream** plafonné | `events:task:{id}`, `events:global` | Historique d'une tâche, activité récente |
| **Consumer Group** | `task_group` (sur `tasks`) | Répartition des messages entre workers |
| **PEL** (*Pending Entries List*) | interne au groupe | Messages livrés mais pas encore acquittés |
| **Hash** | `task:{id}` | État complet d'une tâche |
| **Hash** | `worker:{name}`, `stats:timeline`, `simulation:{id}` | Signal de vie des workers (avec expiration), compteurs par minute, simulations |
| **Sorted Set** | `tasks:index`, `tasks:status:{STATUT}`, `simulations:index` | Tri par date, pagination, filtre et comptage |
| **Set** | `workers`, `simulation:{id}:tasks` | Workers connus, tâches d'une simulation |
| **String** avec expiration | `lock:task:{id}` | Verrou contre le double traitement |

**Fonctionnement de la file**

1. `XADD` ajoute la tâche au stream. Contrairement à une liste lue avec `BRPOP`, le message n'est pas supprimé à la lecture.
2. `XREADGROUP` livre chaque nouveau message à **un seul** worker du groupe. Le message entre alors dans la PEL.
3. Le worker enregistre le résultat, **puis** envoie `XACK`, qui retire le message de la PEL.
4. Si le worker tombe en panne avant `XACK`, le message reste dans la PEL. Un autre worker le trouve avec `XPENDING` et le récupère avec `XCLAIM`.

**Autres mécanismes** : transactions `MULTI/EXEC`, verrouillage optimiste `WATCH` pour la relance, scripts **Lua** pour les opérations atomiques, pipelines et expiration des clés.

## 7. Installation

Commandes prévues pour **Ubuntu 24.04**.

### 7.1 Prérequis

| Outil | Version |
|---|---|
| Redis | 7.0 recommandé (6.2 minimum) |
| Python | 3.12 |
| Node.js | 18 ou 20 et plus, avec npm |
| Git | pour cloner le dépôt |

### 7.2 Récupérer le projet

```bash
git clone https://github.com/<votre-compte>/P04-Redis.git
cd P04-Redis
```

### 7.3 Redis

```bash
sudo apt update
sudo apt install -y redis-server
sudo systemctl enable --now redis-server
redis-cli ping                     # réponse attendue : PONG
```

### 7.4 Python et dépendances du backend

Depuis la racine du projet :

```bash
sudo apt install -y python3-venv
python3 -m venv venv
source venv/bin/activate
pip install -r backend/requirements.txt
```

### 7.5 Node.js et dépendances du frontend

```bash
sudo apt install -y nodejs npm     # Node 18 sur Ubuntu 24.04
cd frontend
npm ci
cd ..
```

### 7.6 Variables d'environnement

```bash
cp backend/.env.example backend/.env
cp frontend/.env.example frontend/.env
```

Les valeurs par défaut conviennent à une installation locale. Les fichiers `.env` sont ignorés par Git.

| Variable (`backend/.env`) | Défaut | Rôle |
|---|---|---|
| `REDIS_HOST`, `REDIS_PORT`, `REDIS_DB` | `localhost`, `6379`, `0` | Connexion à Redis |
| `REDIS_PASSWORD` | vide | Mot de passe Redis, si nécessaire |
| `STREAM_NAME`, `GROUP_NAME` | `tasks`, `task_group` | Stream et groupe de consommateurs |
| `MAX_ATTEMPTS` | `3` | Tentatives avant le statut `FAILED` |
| `MAX_MANUAL_RETRIES` | `3` | Relances manuelles possibles |
| `MAX_DELIVERIES` | `5` | Livraisons maximales d'un même message |
| `CLAIM_IDLE_MS` | `20000` | Inactivité avant récupération d'un message |
| `LOCK_TTL_MS` | `15000` | Durée minimale du verrou |
| `RECOVERY_INTERVAL_S` | `10` | Intervalle de recherche des messages abandonnés |
| `HEARTBEAT_TTL_S` | `15` | Durée de validité du signal d'un worker |
| `CORS_ORIGINS` | `http://localhost:5173,http://127.0.0.1:5173` | Origines autorisées par l'API |
| `TEST_REDIS_DB` | `15` | Base de test ; à définir dans le terminal, voir [Tests](#11-tests) |

Dans `frontend/.env`, `VITE_API_URL` indique l'adresse de l'API (`http://localhost:8000`).

### 7.7 Initialiser Redis

Depuis la racine, avec l'environnement virtuel activé :

```bash
python scripts/init_redis.py
```

Redis n'a pas de schéma à créer. Ce script crée le stream `tasks` et le groupe `task_group` s'ils n'existent pas. Il ne supprime rien et peut être relancé sans risque.

## 8. Lancement

Ouvrir un terminal par processus, à partir de la racine du projet.

**Terminal 1 : backend**

```bash
source venv/bin/activate
cd backend
uvicorn app.main:app --reload --port 8000
```

**Terminal 2 : worker**

```bash
source venv/bin/activate
cd backend
python -m app.worker --name worker-1
```

Pour répartir la charge, lancer d'autres workers avec un nom différent (`--name worker-2`). `Ctrl+C` laisse un worker finir sa tâche avant de s'arrêter.

**Terminal 3 : frontend**

```bash
cd frontend
npm run dev
```

| Service | URL |
|---|---|
| Interface | http://localhost:5173 |
| API | http://localhost:8000 |
| Swagger | http://localhost:8000/docs |
| État de l'API et de Redis | http://localhost:8000/health |

## 9. Données fictives

Avec l'API et au moins un worker démarrés, depuis la racine :

```bash
source venv/bin/activate
python scripts/generate_tasks.py                                  # 100 tâches
python scripts/generate_tasks.py --count 150 --failure-rate 0.1   # personnalisé
python scripts/generate_tasks.py --no-wait                        # sans attendre la fin
```

Les tâches sont réparties entre les trois types. Par défaut, 5 % échouent toujours et 5 % échouent aléatoirement, pour montrer la gestion des erreurs. Le script affiche ensuite un résumé lu dans Redis. La page **Simulation** de l'interface offre la même fonction.

Pour effacer les données du projet dans Redis (**destructif**, confirmation demandée) :

```bash
python scripts/reset_demo.py
```

## 10. Récupération après panne

### Démonstration automatique

Arrêter d'abord les autres workers, car ils pourraient prendre la tâche. L'API n'est pas nécessaire.

```bash
source venv/bin/activate
python scripts/demo_recovery.py
```

Le script crée une tâche, lance un worker qui s'arrête brutalement, montre le message resté dans la PEL, puis lance un second worker qui le récupère et le termine.

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API
    participant R as Redis
    participant W1 as worker-crash
    participant W2 as worker-rescue
    C->>A: POST /tasks
    A->>R: HSET task:id (PENDING) + XADD tasks
    W1->>R: XREADGROUP > (message livré, entre dans la PEL)
    W1->>R: SET lock NX PX + HSET status=PROCESSING
    Note over W1: 💥 crash (kill -9) avant XACK
    W2->>R: XPENDING IDLE 20000 → message de worker-crash
    W2->>R: XCLAIM min-idle 20000 → le message est à worker-2
    W2->>R: SET lock NX (verrou expiré) + HINCRBY attempts
    W2->>W2: traitement
    W2->>R: HSET result + status=COMPLETED
    W2->>R: XACK → PEL vide
```

### Démonstration manuelle

Après avoir créé une tâche depuis l'interface, sans aucun worker actif :

```bash
source venv/bin/activate
cd backend
python -m app.worker --name worker-crash --crash-after-start   # panne pendant la tâche
redis-cli XPENDING tasks task_group - + 10                     # le message est toujours là
python -m app.worker --name worker-2 --claim-idle-ms 5000      # le message est récupéré
```

La reprise attend aussi l'expiration du verrou de la tâche, soit 15 secondes par défaut.

## 11. Tests

Redis doit être démarré. Depuis la racine :

```bash
source venv/bin/activate
cd backend
python -m pytest -v
```

Les tests utilisent la **base Redis n° 15** et la vident entre chaque test. Ils s'arrêtent si elle contient d'autres données, et n'utilisent jamais la base 0. Pour choisir une autre base : `TEST_REDIS_DB=14 python -m pytest -v`.

| Exigence | Tests |
|---|---|
| 1. Disponibilité de l'API | `test_root_and_health`, `test_swagger_available` |
| 2. Création d'une tâche | `test_create_task_writes_hash_and_stream`, `test_create_task_validation`, `test_bulk` |
| 3. Lecture | `test_get_task` |
| 4. Filtrage | `test_list_filter_pagination_and_search` |
| 5. Changements de statut | `test_status_transitions`, `test_events_history`, `test_status_change_moves_indexes_and_logs_event` |
| 6. Consumer Groups | `test_consumer_group_exists_and_distributes` |
| 7. Accusés de réception | `test_xack_only_after_result_saved` |
| 8. Simulation d'échec | `test_failure_retries_then_failed`, `test_transient_failure_can_recover`, `test_retry_rules` |
| 9. Reprise d'une tâche interrompue | `test_recovery.py` (6 tests, dont un vrai crash de processus) |
| 10. 100 tâches | `test_simulation_100_tasks` |

**Build du frontend**

```bash
cd frontend
npm run build
```

**Postman** : importer `docs/postman_collection.json` (variable `baseUrl`, `http://localhost:8000` par défaut).

## 12. API REST

| Méthode | Route | Rôle |
|---|---|---|
| GET | `/` | Message d'accueil et état du service |
| GET | `/health` | État de l'API et de Redis (503 si Redis indisponible) |
| POST | `/tasks` | Créer une tâche (201) |
| GET | `/tasks?status=&page=&page_size=&search=` | Liste filtrée et paginée |
| GET | `/tasks/stats` | Compteurs par statut et taux de réussite |
| POST | `/tasks/bulk` | Créer de 1 à 500 tâches en une transaction |
| GET | `/tasks/{id}` | Détails (404 si inconnue) |
| GET | `/tasks/{id}/events` | Historique des changements de statut |
| POST | `/tasks/{id}/retry` | Relancer une tâche `FAILED` (409 sinon) |
| DELETE | `/tasks/{id}` | Supprimer (409 si `PROCESSING`) |
| GET | `/events/recent` | Activité récente (toutes tâches) |
| GET | `/stats/timeline` | Tâches terminées / échouées par minute |
| GET | `/monitoring` | Stream, groupe, consommateurs, PEL, workers, Redis |
| POST / GET | `/simulations`, `/simulations/{id}` | Lancer et suivre une simulation |

Détails et exemples : [docs/api_documentation.md](docs/api_documentation.md).

## 13. Limites connues

- **Livraison « au moins une fois »** : si un worker s'arrête après le traitement mais avant l'enregistrement du résultat, la tâche est exécutée à nouveau. Des traitements réels devraient donc être idempotents.
- **Persistance** : elle dépend de la configuration du serveur Redis. Activer AOF (`appendonly yes`) réduit la perte de données en cas d'arrêt brutal.
- **Croissance du stream** : les messages acquittés restent dans `tasks`, qui n'est pas plafonné.
- **Recherche** : elle parcourt l'index côté Python, ce qui convient à quelques milliers de tâches.

## 14. Documentation complémentaire

- [Architecture technique](docs/architecture.md)
- [Modèle de données Redis](docs/redis_model.md)
- [Documentation de l'API](docs/api_documentation.md)
- [Explication détaillée de Redis et de la connexion](PROJECT_EXPLAINED.md) (en anglais)
