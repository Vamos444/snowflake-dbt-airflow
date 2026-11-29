# Day 1 — Interview Solutions: Airflow Introduction and Setup

---

**A1** — Apache Airflow is an open-source platform for programmatically authoring, scheduling, and monitoring data pipelines. In one sentence: a cron job can run a script on a schedule, but Airflow adds dependency management between steps, automatic retries, centralized logging, a visual UI, and backfilling — none of which cron provides.

---

**A2** — DAG = Directed Acyclic Graph.

- **Directed** — dependencies flow in one direction only: task A points to task B, meaning B depends on A
- **Acyclic** — no cycles allowed: if A → B → C, then C cannot point back to A

Acyclic matters because a cycle would create an infinite loop — B would wait for C, C would wait for A, A would wait for B, and nothing would ever run. Airflow enforces the acyclic constraint when loading DAG files and raises an error if a cycle is detected.

---

**A3** —

| Term | Definition |
|---|---|
| **DAG** | The pipeline itself — a Python file defining which tasks exist, in what order, and when to run |
| **Task** | One unit of work inside a DAG — one step of the pipeline (an instance of an Operator) |
| **Operator** | The class that defines what a task actually does (run Python, run Bash, run SQL, etc.) |

---

**A4** — Five core components:

| Component | Role |
|---|---|
| **Scheduler** | Reads DAG files, decides which tasks are due, and submits them to the Executor |
| **Executor** | Receives tasks from the Scheduler and runs them (locally or on workers) |
| **Web Server** | Serves the Airflow UI on port 8080 — reads from the Metadata DB |
| **Metadata Database** | Stores all DAG definitions, task run history, connections, variables, and logs references |
| **Worker** | The process that actually executes task code (with SequentialExecutor/LocalExecutor, the Scheduler is the worker; with CeleryExecutor, workers are separate machines) |

---

**A5** — The **Scheduler** is the brain — it reads DAG files, checks schedules, determines which tasks are ready to run, and puts them in a queue. It does not run any task code itself.

The **Executor** is the hands — it picks up tasks from the queue and actually runs them. The Executor is what calls `extract()`, launches a Bash command, or submits a SQL query to Snowflake.

The Executor runs the task code. The Scheduler only orchestrates.

---

**A6** — `>>` sets a downstream dependency. `A >> B` means "B runs only after A succeeds."

```python
extract >> transform >> load
```

This creates a chain: `extract` runs first, then `transform` (only if `extract` succeeds), then `load` (only if `transform` succeeds). It is equivalent to:

```python
transform.set_upstream(extract)
load.set_upstream(transform)
```

---

**A7** — `catchup=True` tells Airflow to create a DAG run for every missed schedule interval between `start_date` and now when the DAG is first unpaused.

With `start_date=datetime(2024, 1, 1)`, `schedule='@daily'`, and today being 2024-12-01, there are approximately **335 missed daily intervals**. When you unpause the DAG, Airflow will create 335 DAG runs and try to execute them all — this can flood your Executor, database, and downstream systems.

**Best practice:** Always set `catchup=False` unless you specifically need historical backfilling, in which case use `airflow dags backfill` with explicit date ranges to control it.

---

**A8** — The Scheduler polls the `dags/` folder on an interval controlled by `dag_discovery_interval` in `airflow.cfg` — the default is **30 seconds** (5 seconds in some versions). The DAG will not appear in the UI until the Scheduler's next poll cycle picks it up.

If it still does not appear after 60 seconds:
1. Check the Scheduler logs for a parse error in your DAG file
2. Confirm the file is in the correct `dags/` folder (`echo $AIRFLOW_HOME/dags`)
3. Run `airflow dags list` from the CLI — if it appears there but not in the UI, force-refresh the browser

---

**A9** — `airflow tasks test <dag_id> <task_id> <execution_date>` runs a single task **immediately** in the current terminal process. The key differences from triggering a full DAG run:

| `airflow tasks test` | Full DAG trigger |
|---|---|
| Runs one task only | Runs all tasks in dependency order |
| Does NOT record in the Metadata DB | Records all runs in DB, visible in UI |
| Does NOT check upstream dependencies | Respects upstream dependencies |
| Output goes to your terminal | Output goes to log files |
| Instant — no Scheduler involvement | Goes through Scheduler → Executor queue |

Use it whenever you are writing a new task and want to verify it works before committing to a full DAG run. It is the fastest feedback loop in Airflow development.

---

**A10** — Task B fails → it enters the `failed` state. Tasks C and D enter the `upstream_failed` state — they never run because an upstream dependency failed.

`upstream_failed` is distinct from `failed`. It means "this task was not attempted — something it depended on broke first." When debugging, always fix the root `failed` task first, then clear and re-run from that point. Clearing a failed task resets it and all its downstream `upstream_failed` tasks so they can run again.

---

**A11** — `retries=2` means: if the task raises an exception, Airflow will retry it up to 2 times before marking it permanently `failed`. `retry_delay=timedelta(minutes=5)` means: wait 5 minutes between each retry attempt.

Full sequence for a failing task:
1. Task runs → exception raised → state: `failed`
2. Airflow waits 5 minutes → state: `up_for_retry`
3. Task runs again (retry 1) → still fails → state: `failed`
4. Airflow waits 5 minutes → state: `up_for_retry`
5. Task runs again (retry 2) → still fails → state: `failed` (permanent)
6. Downstream tasks enter `upstream_failed`

Total attempts = 1 (original) + 2 (retries) = 3 attempts before permanent failure.

---

**A12** — The Metadata Database stores everything Airflow needs to function:
- DAG definitions and their schedules
- Every task run — when it started, finished, what state it ended in
- Connections (database credentials, API keys)
- Variables (key-value config store)
- XCom values (data passed between tasks)
- User accounts and RBAC permissions

By default, Airflow uses **SQLite** — a single file on disk. SQLite is not suitable for production because:
- It does not support concurrent writes — only one process can write at a time
- It only works with `SequentialExecutor` (one task at a time)
- It is not networkable — cannot be shared across multiple machines

Production uses **PostgreSQL** (most common) or **MySQL**, configured via the `sql_alchemy_conn` setting in `airflow.cfg`.

---

**A13** — The first DAG run will execute on **2024-06-02**, not 2024-06-01.

Airflow uses the concept of a **logical date** (formerly `execution_date`). A `@daily` DAG with `start_date=2024-06-01` represents the interval from 2024-06-01 to 2024-06-02. The run for that interval does not execute until the **end** of the interval — midnight on 2024-06-02.

This is one of the most common gotchas in Airflow. The `start_date` is the start of the first interval, not when the first run happens.

---

**A14** —

| Executor | How tasks run | Parallelism |
|---|---|---|
| `SequentialExecutor` | One task at a time, same process as the Scheduler | None — tasks queue up |
| `LocalExecutor` | Multiple tasks in parallel using Python `subprocess` | Yes — up to `parallelism` config value |

Use `LocalExecutor` even for local development because:
- Independent tasks in a DAG can run in parallel, which is realistic
- It uses PostgreSQL or MySQL (not SQLite), which is closer to production
- You can test concurrent task behavior

`SequentialExecutor` is only suitable for the very first "does it work at all" check — it cannot run more than one task simultaneously, which makes multi-task DAGs unrealistically slow.

---

**A15** — When you trigger a DAG manually, Airflow assigns the **current time** as the logical date (execution date), not the `start_date`. So the logical date will be approximately `2024-06-15T<current_time>`.

The `start_date` only controls the earliest interval the Scheduler will create scheduled runs for. Manual triggers (`airflow dags trigger` or the UI ▶ button) always use the current timestamp as the logical date, regardless of `start_date`.

---

**A16** — The problem is `start_date=datetime.now()`. This recalculates every time Airflow parses the DAG file (every 30 seconds). Each parse gives a different `start_date`, which causes:

1. Airflow to continuously create new scheduled runs (the start keeps moving)
2. Instability in the DAG's run history
3. Import warnings or errors in the Scheduler logs

The fix is to use a **fixed, static date**:

```python
start_date=datetime(2024, 1, 1)   # fixed — correct
```

Never use `datetime.now()`, `datetime.today()`, or any dynamic expression for `start_date`. It must be a constant so Airflow can reliably determine which intervals have already been covered.
