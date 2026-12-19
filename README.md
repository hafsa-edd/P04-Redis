# P04-Redis — Plateforme de gestion de tâches asynchrones

Projet universitaire réalisé dans le cadre du module **Bases de données NoSQL**.

P04-Redis est une plateforme de gestion de tâches asynchrones utilisant Redis Streams. Elle permet de recevoir des tâches, de les placer dans une file d'attente, de les traiter en arrière-plan avec des Workers Python et de suivre leur avancement depuis une interface web.

Les traitements métier sont simulés afin de démontrer le fonctionnement de la file, la gestion des erreurs, les nouvelles tentatives et la récupération après une panne de Worker.

---

## Sommaire

1. [Présentation et objectifs](#1-présentation-et-objectifs)
2. [Fonctionnalités](#2-fonctionnalités)
3. [Technologies utilisées](#3-technologies-utilisées)
4. [Architecture](#4-architecture)
5. [Structure du projet](#5-structure-du-projet)
6. [Modélisation des données Redis](#6-modélisation-des-données-redis)
7. [Installation et configuration](#7-installation-et-configuration)
8. [Lancement de l'application](#8-lancement-de-lapplication)
9. [Génération de données fictives](#9-génération-de-données-fictives)
10. [Récupération après une panne](#10-récupération-après-une-panne)
11. [Tests](#11-tests)
12. [Documentation de l'API REST](#12-documentation-de-lapi-rest)
13. [Limites connues](#13-limites-connues)
14. [Documentation complémentaire](#14-documentation-complémentaire)

---

## 1. Présentation et objectifs

La génération de rapports, le traitement de fichiers et l'envoi de notifications sont des opérations qui peuvent prendre du temps.

Lorsqu'elles sont exécutées directement dans une requête HTTP, elles peuvent ralentir l'application et obliger l'utilisateur à attendre la fin du traitement.

Pour résoudre ce problème, P04-Redis utilise une architecture de traitement asynchrone basée sur Redis.

### Objectifs

- Recevoir rapidement les demandes des utilisateurs.
- Placer les tâches dans une file d'attente Redis.
- Exécuter les tâches en arrière-plan avec des Workers Python.
- Suivre l'état et l'historique des tâches.
- Gérer les erreurs et les nouvelles tentatives.
- Récupérer les messages abandonnés lorsqu'un Worker tombe en panne.
- Permettre le suivi des traitements depuis une interface web.

**Remarque :** les opérations métier sont simulées. Aucun service externe réel n'est appelé. Les mécanismes de gestion des tâches, de communication avec Redis et de récupération sont implémentés dans l'application.

---

## 2. Fonctionnalités

La plateforme propose les fonctionnalités suivantes :

### Gestion des tâches

- Création de tâches individuelles.
- Création groupée de 1 à 500 tâches.
- Gestion de trois types de tâches :
  - `GENERATE_REPORT`
  - `PROCESS_FILE`
  - `SEND_NOTIFICATION`
- Consultation de la liste des tâches.
- Recherche et filtrage par statut ou identifiant.
- Affichage des détails et de l'historique.
- Suppression des tâches lorsque leur état le permet.

### Gestion des traitements

- Traitement asynchrone en arrière-plan.
- Répartition des messages entre plusieurs Workers.
- Suivi des statuts :
  - `PENDING`
  - `PROCESSING`
  - `COMPLETED`
  - `FAILED`
- Gestion des erreurs.
- Nouvelles tentatives automatiques.
- Relance manuelle des tâches échouées.

### Récupération et monitoring

- Suivi des messages en attente dans la PEL.
- Récupération des messages abandonnés.
- Surveillance des Workers.
- Suivi du Stream et du Consumer Group.
- Statistiques et historique des événements.
- Simulation de lots de tâches fictives.

---

## 3. Technologies utilisées

| Composant | Technologie |
|---|---|
| Base de données NoSQL | Redis 7 |
| Langage Backend | Python 3.12 |
| Framework Backend | FastAPI |
| Validation des données | Pydantic |
| Serveur API | Uvicorn |
| Client Redis | redis-py |
| Workers | Python |
| Interface Frontend | React 18 |
| Outil de développement Frontend | Vite 5 |
| Navigation | React Router |
| Icônes | lucide-react |
| Tests | pytest |
| Tests API | Postman |

---

## 4. Architecture

L'application repose sur quatre composants principaux :

1. **Frontend React :** interface utilisée pour créer et consulter les tâches.
2. **Backend FastAPI :** reçoit les requêtes HTTP et communique avec Redis.
3. **Redis :** stocke les informations des tâches et les messages à traiter.
4. **Workers Python :** récupèrent les messages et exécutent les traitements en arrière-plan.

### Schéma général

```mermaid
flowchart LR
    U[Utilisateur] --> UI[Frontend React]
    UI -->|HTTP / JSON| API[Backend FastAPI]
    API -->|Création et consultation| R[(Redis)]
    R --> S[Stream tasks]
    S --> CG[Consumer Group task_group]
    CG --> W1[Worker 1]
    CG --> W2[Worker 2]
    W1 -->|Résultat et statut| R
    W2 -->|Résultat et statut| R
    R -->|État des tâches| API
    API --> UI
```

### Fonctionnement général

1. L'utilisateur crée une tâche depuis l'interface React.
2. Le Frontend envoie une requête HTTP au Backend FastAPI.
3. Le Backend valide les informations et utilise le Producer pour enregistrer la tâche dans Redis.
4. Les informations détaillées sont stockées dans un Hash.
5. Un message est publié dans le Stream `tasks`.
6. Un Worker récupère le message grâce au Consumer Group `task_group`.
7. Le Worker exécute le traitement et met à jour les informations de la tâche.
8. Le résultat et le statut sont enregistrés dans Redis.
9. Le Worker confirme le message avec `XACK`.
10. Le Frontend peut consulter l'état actualisé de la tâche via l'API.

### Cycle de vie d'une tâche

```mermaid
stateDiagram-v2
    [*] --> PENDING
    PENDING --> PROCESSING
    PROCESSING --> COMPLETED : Succès
    PROCESSING --> PENDING : Échec avec tentative restante
    PROCESSING --> FAILED : Nombre maximal de tentatives atteint
    PROCESSING --> PROCESSING : Récupération après panne
    FAILED --> PENDING : Relance manuelle
    COMPLETED --> [*]
```

---

## 5. Structure du projet

```text
P04-Redis/
│
├── backend/
│   ├── app/
│   │   ├── __init__.py
│   │   ├── main.py
│   │   ├── models.py
│   │   ├── producer.py
│   │   ├── recovery.py
│   │   ├── redis_config.py
│   │   ├── simulation.py
│   │   ├── simulator.py
│   │   ├── task_manager.py
│   │   └── worker.py
│   │
│   ├── tests/
│   │   ├── conftest.py
│   │   ├── test_api.py
│   │   ├── test_recovery.py
│   │   ├── test_retry_race.py
│   │   ├── test_tasks.py
│   │   └── test_worker.py
│   │
│   ├── requirements.txt
│   └── .env.example
│
├── frontend/
│   ├── src/
│   │   ├── components/
│   │   ├── hooks/
│   │   ├── pages/
│   │   ├── services/
│   │   ├── App.jsx
│   │   ├── main.jsx
│   │   └── styles.css
│   │
│   ├── index.html
│   ├── package.json
│   ├── package-lock.json
│   ├── vite.config.js
│   └── .env.example
│
├── scripts/
│   ├── _common.py
│   ├── init_redis.py
│   ├── generate_tasks.py
│   ├── demo_recovery.py
│   └── reset_demo.py
│
├── docs/
│   ├── api_documentation.md
│   ├── architecture.md
│   ├── postman_collection.json
│   └── redis_model.md
│
├── PROJECT_EXPLAINED.md
├── .gitignore
└── README.md
```

---

## 6. Modélisation des données Redis

Redis est utilisé comme système de stockage NoSQL et comme intermédiaire de communication entre le Backend et les Workers.

Le projet utilise plusieurs structures Redis.

### 6.1 Streams

Le Stream principal est :

```text
tasks
```

Il contient les messages des tâches à traiter.

Commandes principales :

```redis
XADD tasks * task_id 200 type PROCESS_FILE
XRANGE tasks - +
XLEN tasks
```

- `XADD` : ajoute un message.
- `XRANGE` : consulte les messages.
- `XLEN` : compte les messages du Stream.

### 6.2 Consumer Groups

Le groupe de consommateurs utilisé est :

```text
task_group
```

Il permet de répartir les messages entre plusieurs Workers.

Exemple de lecture :

```redis
XREADGROUP GROUP task_group worker1 COUNT 1 STREAMS tasks >
```

### 6.3 Pending Entries List (PEL)

La PEL contient les messages qui ont été livrés à un Worker mais qui ne sont pas encore acquittés.

Commande :

```redis
XPENDING tasks task_group
```

### 6.4 Hashes

Chaque tâche possède un Hash :

```text
task:{id}
```

Exemple :

```redis
HSET task:200 type PROCESS_FILE status PENDING attempts 0
HGETALL task:200
```

Le Hash contient notamment :

- L'identifiant de la tâche.
- Le type.
- Le statut.
- Les paramètres.
- Le nombre de tentatives.
- Le résultat ou l'erreur.

### 6.5 Sorted Sets

Les Sorted Sets permettent d'indexer et de classer les tâches.

Exemples de clés :

```text
tasks:index
tasks:status:{STATUT}
simulations:index
```

Commandes :

```redis
ZADD tasks:index 200 task:200
ZRANGE tasks:index 0 -1
ZCARD tasks:index
```

### 6.6 Sets

Les Sets sont utilisés notamment pour suivre les Workers et les tâches associées aux simulations.

Exemples :

```text
workers
simulation:{id}:tasks
```

Commandes :

```redis
SADD workers worker1
SMEMBERS workers
SISMEMBER workers worker1
```

### 6.7 Verrous et autres mécanismes

Le projet utilise également :

- Des clés String pour les verrous.
- Des expirations pour les clés temporaires.
- Des transactions Redis `MULTI/EXEC`.
- `WATCH` pour le verrouillage optimiste.
- Des scripts Lua pour certaines opérations atomiques.
- Des Streams d'événements pour l'historique.

### Fonctionnement de la récupération

1. `XADD` publie un message dans le Stream.
2. `XREADGROUP` permet à un Worker de récupérer un nouveau message.
3. Le message entre dans la PEL.
4. Le Worker enregistre le résultat.
5. `XACK` retire le message de la PEL après confirmation.
6. En cas de panne avant l'acquittement, le message reste dans la PEL.
7. Un autre Worker peut identifier et récupérer le message avec `XPENDING` et `XCLAIM`.

**Important :** `XACK` retire le message de la PEL, mais ne supprime pas le message du Stream.

---

## 7. Installation et configuration

Les commandes suivantes sont prévues pour Ubuntu 24.04.

### 7.1 Prérequis

| Outil | Version recommandée |
|---|---|
| Ubuntu | 24.04 |
| Redis | 7 |
| Python | 3.12 |
| Node.js | 18 ou version supérieure compatible |
| npm | Version compatible avec Node.js |
| Git | Version récente |

### 7.2 Cloner le dépôt GitHub

```bash
git clone https://github.com/hafsa-edd/P04-Redis.git
cd P04-Redis
```

### 7.3 Installer Redis

```bash
sudo apt update
sudo apt install -y redis-server
```

Démarrer Redis :

```bash
sudo systemctl enable --now redis-server
```

Vérifier son fonctionnement :

```bash
redis-cli ping
```

Résultat attendu :

```text
PONG
```

### 7.4 Installer Python et créer l'environnement virtuel

Depuis la racine du projet :

```bash
sudo apt install -y python3-venv
```

Créer l'environnement virtuel :

```bash
python3 -m venv venv
```

Activer l'environnement :

```bash
source venv/bin/activate
```

Installer les dépendances :

```bash
pip install -r backend/requirements.txt
```

### 7.5 Installer Node.js et les dépendances Frontend

Installer Node.js et npm si nécessaire.

```bash
sudo apt install -y nodejs npm
```

Vérifier les versions :

```bash
node --version
npm --version
```

Installer les dépendances Frontend :

```bash
cd frontend
npm ci
cd ..
```

### 7.6 Configurer les variables d'environnement

Créer les fichiers de configuration locaux à partir des exemples :

```bash
cp backend/.env.example backend/.env
cp frontend/.env.example frontend/.env
```

Les fichiers `.env` contiennent la configuration locale et ne doivent pas être publiés sur GitHub.

Les variables principales du Backend comprennent :

| Variable | Rôle |
|---|---|
| `REDIS_HOST` | Adresse du serveur Redis |
| `REDIS_PORT` | Port Redis |
| `REDIS_DB` | Numéro de la base Redis |
| `REDIS_PASSWORD` | Mot de passe Redis si nécessaire |
| `STREAM_NAME` | Nom du Stream |
| `GROUP_NAME` | Nom du Consumer Group |
| `MAX_ATTEMPTS` | Nombre maximal de tentatives |
| `MAX_MANUAL_RETRIES` | Nombre maximal de relances manuelles |
| `MAX_DELIVERIES` | Nombre maximal de livraisons |
| `CLAIM_IDLE_MS` | Durée d'inactivité avant récupération |
| `LOCK_TTL_MS` | Durée du verrou |
| `RECOVERY_INTERVAL_S` | Intervalle de récupération |
| `HEARTBEAT_TTL_S` | Durée de validité du heartbeat |
| `CORS_ORIGINS` | Origines autorisées par l'API |
| `TEST_REDIS_DB` | Base Redis utilisée pour les tests |

Les valeurs par défaut sont indiquées dans `backend/.env.example`.

Dans `frontend/.env`, la variable `VITE_API_URL` définit l'adresse du Backend.

### 7.7 Initialiser Redis

Depuis la racine du projet, avec l'environnement virtuel activé :

```bash
python scripts/init_redis.py
```

Ce script initialise les structures nécessaires au projet, notamment le Stream `tasks` et le Consumer Group `task_group`, s'ils n'existent pas déjà.

Il est conçu pour ne pas supprimer les données existantes lors de l'initialisation.

---

## 8. Lancement de l'application

L'application utilise trois processus principaux. Ouvrir un terminal distinct pour chacun.

### Terminal 1 : Backend FastAPI

Depuis la racine du projet :

```bash
source venv/bin/activate
cd backend
uvicorn app.main:app --reload --port 8000
```

Le Backend sera disponible sur :

```text
http://localhost:8000
```

### Terminal 2 : Worker Python

Depuis la racine du projet :

```bash
source venv/bin/activate
cd backend
python -m app.worker --name worker-1
```

Le Worker récupère les messages Redis et exécute les traitements.

Pour démarrer un deuxième Worker, utiliser un nom différent dans un autre terminal :

```bash
source venv/bin/activate
cd backend
python -m app.worker --name worker-2
```

### Terminal 3 : Frontend React

Depuis la racine du projet :

```bash
cd frontend
npm run dev
```

L'interface sera disponible sur :

```text
http://localhost:5173
```

### URLs principales

| Service | Adresse |
|---|---|
| Frontend | http://localhost:5173 |
| Backend | http://localhost:8000 |
| Documentation Swagger | http://localhost:8000/docs |
| Santé de l'API | http://localhost:8000/health |

Pour arrêter un processus, utiliser `Ctrl+C` dans son terminal.

---

## 9. Génération de données fictives

Le projet comprend un script de génération de tâches :

```text
scripts/generate_tasks.py
```

Avant de lancer le script, démarrer Redis, le Backend et au moins un Worker.

Activer l'environnement virtuel depuis la racine :

```bash
source venv/bin/activate
```

### Générer 100 tâches

```bash
python scripts/generate_tasks.py
```

### Générer 150 tâches avec un taux d'échec personnalisé

```bash
python scripts/generate_tasks.py --count 150 --failure-rate 0.1
```

### Générer les tâches sans attendre la fin des traitements

```bash
python scripts/generate_tasks.py --no-wait
```

Les tâches générées sont réparties entre les trois types :

- `GENERATE_REPORT`
- `PROCESS_FILE`
- `SEND_NOTIFICATION`

Le script permet de simuler des réussites et des échecs pour observer le fonctionnement des tentatives et des statuts.

Les résultats peuvent varier d'une exécution à l'autre lorsque des échecs aléatoires sont activés.

### Réinitialiser les données de démonstration

Le projet dispose également d'un script :

```bash
python scripts/reset_demo.py
```

**Attention :** cette opération est destructive pour les données du projet dans Redis. Vérifier les données concernées avant de confirmer la réinitialisation.

---

## 10. Récupération après une panne

Le projet intègre un mécanisme de récupération des messages abandonnés lorsqu'un Worker tombe en panne.

### Démonstration automatique

Depuis la racine du projet :

```bash
source venv/bin/activate
python scripts/demo_recovery.py
```

La démonstration effectue les opérations suivantes :

1. Crée une tâche.
2. Lance un premier Worker.
3. Interrompt brutalement ce Worker avant l'acquittement.
4. Vérifie que le message reste dans la PEL.
5. Lance un second Worker.
6. Le second Worker récupère le message abandonné.
7. Le traitement est repris et le message est acquitté.

### Commandes utiles pour observer la PEL

```bash
redis-cli XPENDING tasks task_group
```

Pour consulter les messages du Stream :

```bash
redis-cli XRANGE tasks - +
```

La récupération repose notamment sur les commandes `XPENDING`, `XCLAIM` et `XACK`.

Le délai de récupération dépend de la configuration du projet et de l'expiration du verrou associé à la tâche.

---

## 11. Tests

Le projet utilise pytest pour vérifier le fonctionnement du Backend, la gestion des tâches, les transitions de statuts et les mécanismes de récupération.

### Prérequis

Redis doit être démarré.

Depuis la racine du projet :

```bash
source venv/bin/activate
cd backend
```

Exécuter tous les tests :

```bash
python -m pytest -v
```

Pour afficher uniquement le nombre de tests collectés :

```bash
python -m pytest --collect-only -q
```

### Base Redis utilisée pour les tests

Les tests utilisent par défaut la base Redis numéro 15, qui est vidée entre les tests.

Il est important de ne pas utiliser cette base pour des données personnelles ou des données de démonstration à conserver.

Pour utiliser une autre base de test :

```bash
TEST_REDIS_DB=14 python -m pytest -v
```

### Build du Frontend

Depuis la racine :

```bash
cd frontend
npm run build
```

Cette commande vérifie que le Frontend peut être compilé pour la production.

### Collection Postman

Le fichier suivant contient la collection API :

```text
docs/postman_collection.json
```

Il peut être importé directement dans Postman.

La variable `baseUrl` utilise par défaut :

```text
http://localhost:8000
```

---

## 12. Documentation de l'API REST

Le Backend expose une API REST permettant de gérer les tâches et de consulter leur état.

### Principales routes

| Méthode | Route | Description |
|---|---|---|
| GET | `/` | Message d'accueil et état du service |
| GET | `/health` | État de l'API et de Redis |
| POST | `/tasks` | Créer une tâche |
| GET | `/tasks` | Lister les tâches |
| GET | `/tasks/stats` | Consulter les statistiques |
| POST | `/tasks/bulk` | Créer plusieurs tâches |
| GET | `/tasks/{id}` | Consulter les détails d'une tâche |
| GET | `/tasks/{id}/events` | Consulter l'historique |
| POST | `/tasks/{id}/retry` | Relancer une tâche échouée |
| DELETE | `/tasks/{id}` | Supprimer une tâche |
| GET | `/events/recent` | Consulter les événements récents |
| GET | `/stats/timeline` | Consulter les statistiques temporelles |
| GET | `/monitoring` | Consulter les informations de monitoring |
| POST / GET | `/simulations` | Créer et consulter des simulations |

### Documentation interactive

Une fois le Backend démarré, ouvrir :

```text
http://localhost:8000/docs
```

Cette interface Swagger permet de consulter les routes, les paramètres et les réponses de l'API.

Pour les détails et les exemples, consulter :

```text
docs/api_documentation.md
```

---

## 13. Limites connues

Le projet est un prototype universitaire destiné à démontrer les mécanismes de traitement asynchrone avec Redis.

Ses principales limites sont :

- **Traitements simulés :** les générations de rapports, traitements de fichiers et notifications ne font pas appel à des services métier externes.
- **Livraison au moins une fois :** dans certains scénarios de panne, un traitement peut être exécuté plusieurs fois. Des traitements réels devraient donc être idempotents.
- **Persistance Redis :** la conservation des données dépend de la configuration de persistance du serveur Redis.
- **Croissance du Stream :** les messages acquittés restent dans le Stream tant qu'une politique de nettoyage n'est pas appliquée.
- **Recherche :** la recherche dans les tâches est adaptée à un volume limité de données.
- **Sécurité :** une mise en production nécessiterait une authentification, une gestion renforcée des accès et une configuration sécurisée des secrets.

### Améliorations possibles

- Ajouter une authentification des utilisateurs.
- Mettre en place une politique de sauvegarde Redis.
- Ajouter des mécanismes de journalisation centralisée.
- Réaliser des tests de charge.
- Améliorer les métriques de performance.
- Intégrer de vrais services de traitement.

---

## 14. Documentation complémentaire

Des documents complémentaires sont disponibles dans le dossier `docs/` :

- [Architecture technique](docs/architecture.md)
- [Modèle de données Redis](docs/redis_model.md)
- [Documentation de l'API](docs/api_documentation.md)
- [Collection Postman](docs/postman_collection.json)

Un document supplémentaire présente les explications détaillées du projet :

- [PROJECT_EXPLAINED.md](PROJECT_EXPLAINED.md)

---

## Auteur et dépôt

**Projet :** P04-Redis — Plateforme de gestion de tâches asynchrones

**Module :** Bases de données NoSQL

**Dépôt GitHub :** [https://github.com/hafsa-edd/P04-Redis](https://github.com/hafsa-edd/P04-Redis)

