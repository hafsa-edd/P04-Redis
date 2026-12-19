# P04: Asynchronous Task Platform on Redis Streams

This document explains what the project does, how the application connects to Redis, and every Redis feature it uses. Redis is the project's only data store: it is the **database**, the **message queue**, the **lock manager** and the **event log** at the same time.

**Contents**

1. [The project in brief](#1-the-project-in-brief)
2. [Architecture](#2-architecture)
3. [How the app connects to Redis](#3-how-the-app-connects-to-redis)
4. [The data model: every key](#4-the-data-model-every-key)
5. [Every Redis feature used](#5-every-redis-feature-used)
6. [The main flows, command by command](#6-the-main-flows-command-by-command)
7. [Crash recovery and delivery guarantees](#7-crash-recovery-and-delivery-guarantees)
8. [Which API route runs which Redis commands](#8-which-api-route-runs-which-redis-commands)
9. [Full command reference](#9-full-command-reference)
10. [Persistence, security and known limits](#10-persistence-security-and-known-limits)
11. [Running and inspecting the project](#11-running-and-inspecting-the-project)

---

## 1. The project in brief

Some operations (generating a report, processing a file, sending a notification) are too slow to run inside an HTTP request. This platform accepts the request immediately, queues it in Redis, and lets separate worker processes do the work in the background. Users can follow each task, retry failures, and see interrupted tasks recovered after a worker crash.

The work itself is simulated (a delay, optional failures and fake results). The queueing, tracking and recovery are real.

| Layer | Technology | Role |
|---|---|---|
| Data store and queue | **Redis 7.0** | Stores all state and carries all messages |
| Redis client | **redis-py** (`redis>=5.0`) | Connection pool, commands, pipelines |
| API | Python 3.12, FastAPI, Pydantic v2, Uvicorn | Validates requests, reads and writes Redis |
| Workers | Plain Python processes | Consume the stream and run the tasks |
| Interface | React 18, Vite, React Router, lucide-react | Dashboard, tasks, simulation, monitoring |
| Configuration | python-dotenv | Loads `backend/.env` |
| Tests | pytest (38 tests), httpx, Postman | Run against a real Redis, in a separate database |

### Task statuses

```mermaid
stateDiagram-v2
    [*] --> PENDING : task created
    PENDING --> PROCESSING : a worker takes it
    PROCESSING --> COMPLETED : success
    PROCESSING --> PENDING : failure, attempts left
    PROCESSING --> FAILED : failure on the last attempt
    PROCESSING --> PROCESSING : worker died, another one takes over
    FAILED --> PENDING : manual retry
```

## 2. Architecture

```mermaid
flowchart LR
    UI[React interface :5173] -- HTTP/JSON --> API[FastAPI :8000]
    API -- "redis-py over TCP" --> R[(Redis :6379)]
    W1[worker-1] -- "redis-py over TCP" --> R
    W2[worker-2] -- "redis-py over TCP" --> R
```

- **The browser never talks to Redis.** It calls the API, which is the only HTTP entry point.
- **The API and the workers never talk to each other.** They communicate only through Redis, so either side can be restarted without the other.
- **Workers scale horizontally.** Starting another worker with a new name is enough for it to receive a share of the messages.

| File | Redis responsibility |
|---|---|
| [redis_config.py](backend/app/redis_config.py) | Settings, shared client, group creation, key names |
| [producer.py](backend/app/producer.py) | Creates tasks in one transaction |
| [task_manager.py](backend/app/task_manager.py) | Statuses, indexes, history, locks, Lua scripts, retry, delete |
| [worker.py](backend/app/worker.py) | Reads the stream, processes, acknowledges, sends heartbeats |
| [recovery.py](backend/app/recovery.py) | Finds and claims abandoned messages |
| [simulation.py](backend/app/simulation.py) | Creates batches of tasks and aggregates their progress |
| [main.py](backend/app/main.py) | HTTP routes, error handling, monitoring |

---

## 3. How the app connects to Redis

All connection code lives in [redis_config.py](backend/app/redis_config.py). The API, the workers and the maintenance scripts that access Redis directly all use it, so they share the same settings and key names.

### 3.1 Settings come from the environment

At import time, python-dotenv loads `backend/.env` if it exists. The `Settings` class then reads the environment variables and falls back to defaults, so the project also works with no `.env` file on a local Redis.

| Variable | Default | Meaning |
|---|---|---|
| `REDIS_HOST` | `localhost` | Server address |
| `REDIS_PORT` | `6379` | Server port |
| `REDIS_DB` | `0` | Logical database number |
| `REDIS_PASSWORD` | empty | Sent only if set |
| `REDIS_SOCKET_TIMEOUT` | `10` | Seconds to wait for a reply |
| `STREAM_NAME` | `tasks` | Name of the task stream |
| `GROUP_NAME` | `task_group` | Name of the consumer group |

### 3.2 One shared client per process

```python
@lru_cache
def get_redis() -> redis.Redis:
    s = get_settings()
    return redis.Redis(
        host=s.redis_host,
        port=s.redis_port,
        db=s.redis_db,
        password=s.redis_password,
        decode_responses=True,
        socket_connect_timeout=5,
        socket_timeout=s.redis_socket_timeout,
        health_check_interval=30,
    )
```

| Option | Why it is there |
|---|---|
| `@lru_cache` | The function body runs once per process. Every later call returns the same client. |
| `decode_responses=True` | Redis returns bytes. This converts them to Python strings. |
| `socket_connect_timeout=5` | Gives up after 5 s if the server cannot be reached. |
| `socket_timeout=10` | Gives up if a reply takes longer than 10 s. |
| `health_check_interval=30` | If a connection has been idle for 30 s or more, redis-py checks it with `PING` before using it. |

Three consequences matter:

- **A connection pool is included.** A `redis.Redis` client owns a pool. Each command borrows a TCP connection and returns it afterwards. FastAPI runs these synchronous routes in a thread pool, so several requests can use the client safely at the same time.
- **The connection is lazy.** Creating the client opens no socket. The first command does.
- **The timeout must exceed the blocking read.** Workers wait up to 2 s for a message (`BLOCK 2000`), which fits inside the 10 s socket timeout. Setting `REDIS_SOCKET_TIMEOUT` below 2 would make idle workers fail with timeouts.

### 3.3 How API routes get the client

FastAPI injects the shared client through a dependency:

```python
def redis_dep() -> redis.Redis:
    return get_redis()

@app.get("/tasks/stats")
def tasks_stats(r: redis.Redis = Depends(redis_dep)):
    return task_manager.get_stats(r)
```

Business functions always receive the client `r` as an argument and never create their own, which makes them easy to test.

### 3.4 What happens at startup

Both the API (in its `lifespan` function) and each worker (in `setup()`) call `ensure_group()`:

```python
r.xgroup_create(s.stream_name, s.group_name, id="0", mkstream=True)
```

- `MKSTREAM` creates the stream if it does not exist.
- `id="0"` makes the group start at the beginning of the stream, so tasks published before the group existed are still delivered.
- If the group already exists, Redis answers `BUSYGROUP`. The code treats this as normal, so the call is safe to repeat.

### 3.5 What happens when Redis is down

| Situation | Behaviour |
|---|---|
| API starts without Redis | It starts anyway. The error is ignored at startup. |
| `GET /health` | Returns **503** with `redis.status = "down"`. |
| `GET /` | Returns 200 with `redis: "down"`. |
| Any other route | A global handler turns `ConnectionError` and `TimeoutError` into **503**. |
| Running worker loses the connection | Logs the error, waits 3 s and tries again (1 s for other errors, including timeouts). |
| Worker starts without Redis | It exits with an error, because its setup runs outside the retry loop. |

### 3.6 A separate database for tests

Redis has numbered logical databases. The application uses **database 0**, and the tests use **database 15** (`TEST_REDIS_DB`). Tests run `FLUSHDB` between cases, so [conftest.py](backend/tests/conftest.py) refuses database 0 and stops if database 15 holds data without the marker key `p04:test-db`.

---

## 4. The data model: every key

Redis has no tables. Data is organised by key names, with `:` as a separator by convention.

| Key | Type | Content | Expires |
|---|---|---|---|
| `tasks` | Stream | The queue of work to do | No |
| `task:{id}` | Hash | Current state of one task | No |
| `tasks:index` | Sorted Set | All task IDs, scored by creation time (ms) | No |
| `tasks:status:{STATUS}` | Sorted Set | Task IDs in that status (four keys) | No |
| `events:task:{id}` | Stream | History of one task, about 200 entries max | No |
| `events:global` | Stream | Recent activity, about 1000 entries max | No |
| `lock:task:{id}` | String | Name of the lock's owner | **15 s or more** (5 s for a delete) |
| `worker:{name}` | Hash | Worker heartbeat: state, counters, PID | **15 s** |
| `workers` | Set | Names of all workers ever seen | No |
| `stats:timeline` | Hash | `minute\|STATUS` → number of finished tasks | No |
| `simulation:{id}` | Hash | Settings of one simulation | No |
| `simulation:{id}:tasks` | Set | IDs of its tasks | No |
| `simulations:index` | Sorted Set | Simulation IDs, scored by date | No |

The consumer group `task_group` is not a key. It is part of the `tasks` stream.

### The central idea: queue and state are separate

- The **stream** says *what must be done*. Its entries are not modified.
- The **hash** says *where each task stands*. It changes at every step.

One task can have several stream messages, because each retry publishes a new one. The hash field `stream_id` records which message is the current one.

### Fields of `task:{id}`

| Fields | Meaning |
|---|---|
| `task_id`, `task`, `task_type`, `params` | Identity and input (`params` is stored as JSON text) |
| `status` | `PENDING`, `PROCESSING`, `COMPLETED` or `FAILED` |
| `created_at`, `created_ts`, `started_at`, `completed_at` | Dates. `created_ts` (ms) is the score in the sorted sets |
| `result`, `error` | Output as JSON, or the last error |
| `attempts`, `manual_retries` | Counters for automatic attempts and manual retries |
| `worker_id`, `stream_id`, `simulation_id` | Last worker, current message, parent simulation |

Hash values are always strings, so `parse_task()` converts numbers and JSON back to Python types when reading.

---

## 5. Every Redis feature used

### 5.1 Streams

A stream is an append-only log. Each entry has fields and a unique, increasing ID such as `1797347835683-0` (milliseconds, then a sequence number).

```
XADD tasks * task_id 6ef3… task "Monthly report" task_type GENERATE_REPORT params {…}
```

The project uses streams in two ways: `tasks` as a **work queue**, and `events:*` as **history logs**.

*Why not a List?* With a simple `LPUSH`/`BRPOP` queue, a message disappears when it is read. If the worker then crashes, the task is lost. A stream keeps the message and tracks whether it was handled.

### 5.2 Consumer groups

A consumer group shares a stream between several workers.

```
XREADGROUP GROUP task_group worker-1 COUNT 1 BLOCK 2000 STREAMS tasks >
```

- `>` asks for messages never delivered to the group. Each one goes to **a single** worker.
- `COUNT 1` takes one task at a time, so a slow worker does not hoard work.
- The ID `0` instead of `>` returns the worker's **own** unacknowledged messages. Each worker does this at startup, to resume its work after a restart under the same name.

### 5.3 Blocking reads

`BLOCK 2000` makes Redis hold the request for up to 2 s until a message arrives. Workers react immediately without constantly polling.

### 5.4 Acknowledgements and the Pending Entries List

A delivered message enters the group's **Pending Entries List (PEL)**, with its consumer, idle time and delivery count. `XACK` removes it. The worker acknowledges only **after** saving the result, so a crash leaves the message in the PEL instead of losing it.

### 5.5 Claiming abandoned messages

- `XPENDING tasks task_group` gives a summary of the PEL.
- `XPENDING tasks task_group IDLE 20000 - + 10` lists messages idle for at least 20 s.
- `XCLAIM tasks task_group worker-2 20000 <id>` transfers one to `worker-2`, only if it is **still** idle for 20 s.

`XCLAIM` resets the idle time, so if two workers try at once, only the first succeeds.

### 5.6 Capped streams

History streams are written with `MAXLEN ~ 200` (per task) or `MAXLEN ~ 1000` (global). The `~` lets Redis trim approximately, which is cheaper than an exact limit.

### 5.7 Hashes

Hashes store the tasks, worker heartbeats, simulations and statistics. Fields can be read or changed individually (`HGET`, `HMGET`, `HSET`, `HDEL`) without rewriting the whole object.

### 5.8 Atomic counters

`HINCRBY` increments a hash field on the server, so simultaneous increments are never lost. It counts task `attempts` and the finished tasks per minute in `stats:timeline`.

### 5.9 Sorted Sets as indexes

Redis has no `WHERE` or `ORDER BY`, so the project maintains its own indexes:

| Need | Command |
|---|---|
| Newest tasks, page by page | `ZREVRANGE tasks:index 0 19` |
| Only the failed tasks | `ZREVRANGE tasks:status:FAILED 0 19` |
| Number of completed tasks | `ZCARD tasks:status:COMPLETED`, in constant time |

When a status changes, the ID moves from one sorted set to another in the same transaction as the hash update.

### 5.10 Sets

Sets hold unique, unordered members: the known worker names (`workers`) and the tasks of a simulation. Commands: `SADD`, `SMEMBERS`, `SREM`.

### 5.11 Strings as distributed locks

```
SET lock:task:{id} worker-1 NX PX 15000
```

- `NX` sets the key only if it does not exist, so only one worker gets the lock.
- `PX` makes it expire, so a dead worker cannot block a task forever.

The lifetime is the larger of `LOCK_TTL_MS` (15 s) and the expected duration plus 5 s. The API takes the same lock before deleting a task, so it cannot delete one that a worker is running.

### 5.12 Key expiration (TTL)

Besides locks, TTL powers **worker heartbeats**. Each worker rewrites `worker:{name}` and calls `EXPIRE` with 15 s. If it dies, the key disappears by itself and the Monitoring page shows the worker offline. The name stays in the `workers` set, which is how the page knows the worker existed.

### 5.13 Transactions (MULTI/EXEC)

Commands between `MULTI` and `EXEC` run as one block, with no other client's command in between. The project uses them to create tasks, change statuses, retry and delete. Without them, a reader could see a hash marked `COMPLETED` while the index still says `PROCESSING`.

Redis transactions have no rollback: if one command fails while running, the others still apply.

### 5.14 Optimistic locking (WATCH)

A manual retry must first check that the task is `FAILED`. `WATCH task:{id}` monitors the key during that check. If another client changes it before `EXEC`, Redis cancels the transaction and the code starts over. Several simultaneous clicks on "Retry" therefore create a single message, which `test_concurrent_retries_create_only_one_message` verifies.

### 5.15 Pipelines

A pipeline sends many commands in one network round trip. The project uses both forms:

- `pipeline(transaction=True)`: grouped **and** atomic, for writes.
- `pipeline(transaction=False)`: grouped only, for reads such as loading the 20 hashes of a page.

### 5.16 Lua scripts

Redis runs a Lua script atomically. The project sends two with `EVAL`, both defined in [task_manager.py](backend/app/task_manager.py).

**Publish a message and record its ID**

```lua
local id = redis.call('XADD', KEYS[1], '*', unpack(ARGV))
redis.call('HSET', KEYS[2], 'stream_id', id)
return id
```

`XADD` generates the ID, and a plain `MULTI` block cannot reuse one command's result in the next. Without the script, a fast worker could receive the message before `stream_id` was updated, consider it obsolete and acknowledge it, leaving the task `PENDING` forever. [test_retry_race.py](backend/tests/test_retry_race.py) covers this case.

**Release a lock only if you own it**

```lua
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
```

If a lock expired and another worker took it, a simple `DEL` would remove the new owner's lock.

### 5.17 Introspection

`XINFO STREAM`, `XINFO GROUPS`, `XINFO CONSUMERS`, `XPENDING`, `INFO`, `TTL` and `PING` feed the Monitoring page and the health check. They give the stream length, group lag, idle consumers, memory use and Redis version.

### 5.18 Incremental key scanning

Maintenance scripts use `SCAN` to find keys by pattern. Unlike `KEYS`, it works in small steps and does not block the server.

### 5.19 Logical databases

Database 0 holds the application data and database 15 the test data (see [3.6](#36-a-separate-database-for-tests)).

### Not used

Pub/Sub, Lists, `XAUTOCLAIM`, keyspace notifications, Redis Cluster, Sentinel, replication, and the JSON and Search modules. The interface refreshes by calling the API at regular intervals, not through push messages.

---

## 6. The main flows, command by command

### 6.1 Creating a task

`POST /tasks` → `create_task()` in [producer.py](backend/app/producer.py):

```
MULTI
  HSET  task:{id} status PENDING …              state
  ZADD  tasks:index <ms> {id}                   general index
  ZADD  tasks:status:PENDING <ms> {id}          status index
  XADD  events:task:{id} MAXLEN ~ 200 …         task history
  XADD  events:global MAXLEN ~ 1000 …           global history
  EVAL  → XADD tasks … + HSET stream_id         publication
EXEC
```

`POST /tasks/bulk` and simulations repeat these six commands for each task (500 at most) in a single transaction.

### 6.2 Processing a task

```mermaid
sequenceDiagram
    participant W as Worker
    participant R as Redis
    W->>R: XREADGROUP … >
    R-->>W: message (now in the PEL)
    W->>R: HGETALL task:{id}
    Note over W: checks: exists? finished? current message?
    W->>R: SET lock:task:{id} NX PX
    W->>R: HINCRBY attempts
    W->>R: MULTI … status PROCESSING … EXEC
    W->>R: heartbeat "busy" (HSET + EXPIRE)
    Note over W: runs the task
    W->>R: MULTI … result + status COMPLETED … EXEC
    W->>R: XACK
    W->>R: EVAL release lock
    W->>R: heartbeat "idle"
```

The order is the key point: **save the result, then acknowledge**.

### 6.3 When a task fails

- **Attempts left** (fewer than `MAX_ATTEMPTS`, 3 by default): the worker releases the lock, then in one transaction sets the status to `PENDING` and publishes a new message. It then acknowledges the old one.
- **Last attempt**: the status becomes `FAILED`, the error is saved and the message acknowledged.
- **Manual retry**: `POST /tasks/{id}/retry` resets `attempts` and publishes a new message, up to `MAX_MANUAL_RETRIES` (3) times.

### 6.4 Deleting a task

The API takes the task's lock and refuses with **409** if a worker holds it or the task is `PROCESSING`. Otherwise one transaction removes the hash, the history, the index entries and the stream message (`XDEL`). The global log keeps a `DELETED` event.

### 6.5 Listing and searching

- **Without search**: `ZCARD` for the total, `ZREVRANGE` for one page of IDs, then a pipeline of `HGETALL`.
- **With search**: Redis cannot search text here, so the code reads every ID in the index, loads the names in a pipeline and filters them in Python.

---

## 7. Crash recovery and delivery guarantees

Every 10 s (`RECOVERY_INTERVAL_S`), between two tasks, each worker looks for abandoned messages:

```mermaid
flowchart TD
    A["XPENDING … IDLE 20000"] --> B["XRANGE: read the message without claiming it"]
    B --> C{"Lock still present?"}
    C -- yes --> D["Skip: the worker is slow, not dead"]
    C -- no --> E["XCLAIM with min-idle 20000"]
    E --> F{"Delivered more than 5 times?"}
    F -- yes --> G["Mark FAILED, XACK"]
    F -- no --> H["Process normally, then XACK"]
```

A message that keeps crashing workers is called a *poison message*. The `MAX_DELIVERIES` limit (5) stops it from circulating forever.

### At-least-once delivery

A message may be delivered more than once. These checks reduce duplicate processing:

| Protection | Redis mechanism |
|---|---|
| One worker at a time per task | Lock with `SET NX PX` |
| Finished tasks are not run again | Status check in the hash |
| Old messages are ignored | Comparison with `stream_id` |
| One winner per abandoned message | `XCLAIM` with a minimum idle time |
| No double manual retry | `WATCH` / `MULTI` / `EXEC` |

This is **not** exactly-once. If a worker crashes after doing the work but before saving the result, the task runs again. Real tasks with external effects would have to be idempotent, meaning safe to repeat.

---

## 8. Which API route runs which Redis commands

| Route | Main Redis commands |
|---|---|
| `GET /` | `PING` |
| `GET /health` | `PING`, `INFO server` |
| `POST /tasks`, `POST /tasks/bulk` | `MULTI`, `HSET`, `ZADD`, `XADD`, `EVAL`, `EXEC` |
| `GET /tasks` | `ZCARD`, `ZREVRANGE`, `HGETALL` (plus `HGET` when searching) |
| `GET /tasks/stats` | `ZCARD` × 5 |
| `GET /tasks/{id}` | `HGETALL` |
| `GET /tasks/{id}/events` | `EXISTS`, `XRANGE` |
| `POST /tasks/{id}/retry` | `WATCH`, `HGETALL`, `MULTI`, `HSET`, `HDEL`, `ZREM`, `ZADD`, `XADD`, `EVAL`, `EXEC` |
| `DELETE /tasks/{id}` | `HGETALL`, `SET NX PX`, `HGET`, `MULTI`, `DEL`, `ZREM`, `XDEL`, `SREM`, `XADD`, `EXEC`, `EVAL` |
| `GET /events/recent` | `XREVRANGE` |
| `GET /stats/timeline` | `HMGET` |
| `GET /monitoring` | `ZCARD`, `XINFO` × 3, `XPENDING`, `SMEMBERS`, `HGETALL`, `TTL`, `INFO` |
| `POST /simulations` | Same as bulk creation, then `HSET`, `SADD`, `ZADD`, followed by the reads of `GET /simulations/{id}` |
| `GET /simulations` | `ZREVRANGE`, `HGETALL` |
| `GET /simulations/{id}` | `HGETALL`, `SMEMBERS`, `HMGET` |

## 9. Full command reference

| Family | Commands | Used for |
|---|---|---|
| Streams | `XADD`, `XRANGE`, `XREVRANGE`, `XDEL` | Publish, read history, delete a message |
| Consumer groups | `XGROUP CREATE`, `XREADGROUP`, `XACK`, `XPENDING`, `XCLAIM` | Distribution, acknowledgement, recovery |
| Stream info | `XINFO STREAM`, `XINFO GROUPS`, `XINFO CONSUMERS` | Monitoring |
| Hashes | `HSET`, `HGET`, `HGETALL`, `HMGET`, `HDEL`, `HINCRBY` | Tasks, heartbeats, counters |
| Sorted Sets | `ZADD`, `ZREM`, `ZCARD`, `ZREVRANGE`, `ZSCORE` | Indexes, pagination, counts |
| Sets | `SADD`, `SREM`, `SMEMBERS` | Workers, simulation members |
| Strings | `SET NX PX`, `GET` (in Lua) | Locks |
| Keys | `DEL`, `EXISTS`, `EXPIRE`, `TTL`, `TYPE`, `SCAN` | Cleanup, expiration, maintenance |
| Transactions | `MULTI`, `EXEC`, `WATCH` | Atomic writes, optimistic locking |
| Scripting | `EVAL` | Publishing, lock release |
| Server | `PING`, `INFO` | Health and monitoring |
| Tests only | `FLUSHDB`, `DBSIZE`, `XLEN`, `ZRANGE` | Isolation and assertions |

`ZSCORE`, `TYPE` and `SCAN` appear only in the scripts and tests. The minimum server version is **Redis 6.2**, needed for the `IDLE` option of `XPENDING`. The group `lag` value requires **Redis 7.0**.

---

## 10. Persistence, security and known limits

### Persistence

Redis works in memory, so durability depends on the server configuration and not on this application. The development server checked on 18 December 2026 (Redis 7.0.15, standalone) had:

| Setting | Value | Effect |
|---|---|---|
| `save` | `3600 1 300 100 60 10000` | RDB snapshots: after 1 h with 1 change, 5 min with 100, or 1 min with 10,000 |
| `appendonly` | `no` | No AOF log of each write |
| `maxmemory-policy` | `noeviction` | Redis never evicts keys to free memory |

With snapshots only, a sudden server crash can lose the writes made since the last one. For production, enable AOF: `appendonly yes` with `appendfsync everysec` limits the loss to about one second.

### Security

- The password comes from `.env`, which Git ignores. No secret is written in the code.
- The development server listens on `127.0.0.1` only, with protected mode enabled.
- The client does not configure TLS. A remote Redis would need it, as well as a password.
- Pydantic validates all input before it reaches Redis, and CORS allows only the configured origins.

### Known limits

- **The `tasks` stream keeps growing.** `XACK` does not delete messages, and this stream has no `MAXLEN`. Trimming it would need care, to avoid removing unprocessed messages.
- **Tasks never expire.** Their hashes and histories remain until they are deleted.
- **Search reads the whole index.** This is fine for thousands of tasks, not millions.
- **Long tasks can look offline.** The heartbeat is not renewed during a task, so one lasting more than 15 s makes its worker appear offline until it finishes.
- **The lock is not renewed.** If a task runs longer than its lock, another worker may start it in parallel.
- **The group is created only at startup.** If the stream is deleted while workers are running, restart a worker or the API to recreate it.

---

## 11. Running and inspecting the project

Full installation steps are in [README.md](README.md). Once everything is installed, use one terminal per process:

```bash
# API, from backend/ with the virtual environment active
uvicorn app.main:app --reload --port 8000

# Workers, from backend/ (start as many as needed, with different names)
python -m app.worker --name worker-1
python -m app.worker --name worker-2

# Interface, from frontend/
npm run dev
```

| Script | Purpose |
|---|---|
| [init_redis.py](scripts/init_redis.py) | Creates the group and indexes tasks from the first version |
| [generate_tasks.py](scripts/generate_tasks.py) | Creates 100 tasks through the API and follows them |
| [demo_recovery.py](scripts/demo_recovery.py) | Shows a crash followed by a recovery (stop other workers first) |
| [reset_demo.py](scripts/reset_demo.py) | **Deletes** the project's data, after confirmation |

### Looking inside Redis

```bash
redis-cli XLEN tasks                               # messages in the stream
redis-cli XRANGE tasks - + COUNT 3                 # oldest messages
redis-cli XINFO GROUPS tasks                       # group state and lag
redis-cli XPENDING tasks task_group - + 10         # unacknowledged messages
redis-cli HGETALL task:<task_id>                   # one task
redis-cli ZCARD tasks:status:COMPLETED             # completed tasks
redis-cli XRANGE events:task:<task_id> - +         # history of a task
redis-cli TTL worker:worker-1                      # seconds before "offline"
redis-cli MONITOR                                  # every command live (development only)
```

### More detail

- [docs/redis_model.md](docs/redis_model.md): data model (in French)
- [docs/architecture.md](docs/architecture.md): architecture (in French)
- [docs/api_documentation.md](docs/api_documentation.md): API routes and examples (in French)
