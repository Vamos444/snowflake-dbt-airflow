# Day 1 — Apache Airflow: Introduction and Setup

## What You Will Learn

1. **What is Airflow?** — Where it fits in the data engineering stack and what problem it solves
2. **Core concepts** — DAG, Task, Operator, Scheduler, Executor, Worker, Metadata DB
3. **Airflow architecture** — How the components talk to each other
4. **Installation** — Install Airflow locally with pip, configure the environment
5. **First DAG** — Write a DAG file, run it, understand what Airflow does behind the scenes
6. **Airflow UI** — Navigate the web interface, trigger a DAG, read logs

---

## Concept 1 — What is Airflow?

### The Problem Airflow Solves

In a data pipeline you have multiple steps that must run **in order** and **on a schedule**:

```
Every day at 6am:
  1. Extract data from Postgres → upload to S3
  2. Run dbt models (only after step 1 finishes)
  3. Send a Slack notification (only after step 2 finishes)
  4. If step 2 fails → alert the on-call engineer
```

You could string these together with cron jobs and shell scripts. But then:
- No visibility into which step failed
- No automatic retries on failure
- No way to backfill missed runs
- No dependency tracking between steps
- No single place to see pipeline history

**Apache Airflow solves this.** It is an open-source platform for programmatically authoring, scheduling, and monitoring data pipelines. You write pipelines as Python code, and Airflow handles scheduling, execution, retries, alerting, and logging.

### Where Airflow Fits in the Modern Data Stack

```
Data Sources (APIs, DBs, files)
        │
        ▼
  ┌─────────────────────────────────────────┐
  │            Apache Airflow               │
  │   Orchestrates the full pipeline:       │
  │   - When to run each step               │
  │   - In what order                       │
  │   - What to do on failure               │
  │   - How to retry                        │
  └─────────────────────────────────────────┘
        │              │              │
        ▼              ▼              ▼
  Extract &       Transform       Load to
  Load (EL)       (dbt run)       BI Tool
  Fivetran /                      Tableau /
  Python script                   Looker
```

Airflow does not move or transform data itself — it **orchestrates** other tools that do. It is the conductor, not the musician.

### What Makes Airflow Different from a Cron Job

| | Cron | Airflow |
|---|---|---|
| Dependency management | None — steps run independently | Full — step B waits for step A |
| Failure handling | Silent — you find out later | Alerts, retries, automatic failure tracking |
| Visibility | None | Web UI with per-task logs and history |
| Backfilling | Manual | Built-in — rerun past dates with one command |
| Code | Shell scripts | Python — versioned in Git |
| Parallelism | Manual | Built-in — independent tasks run in parallel |

---

## Concept 2 — Core Concepts

### DAG — Directed Acyclic Graph

A **DAG** is the pipeline itself. It is a Python file that defines:
- Which tasks exist
- In what order they run (the dependencies between them)
- When the pipeline runs (the schedule)

"Directed" means dependencies flow in one direction (A → B → C).
"Acyclic" means no loops — C cannot depend on A if A depends on C.

```python
# A simple DAG with 3 tasks in sequence
extract >> transform >> load
```

```
extract  →  transform  →  load
```

### Task

A **task** is one unit of work inside a DAG — one step of the pipeline. Tasks are instances of **Operators**.

### Operator

An **Operator** defines what a task does. Airflow ships with many built-in operators:

| Operator | What it does |
|---|---|
| `PythonOperator` | Runs a Python function |
| `BashOperator` | Runs a shell command |
| `PostgresOperator` | Runs SQL on a Postgres database |
| `SnowflakeOperator` | Runs SQL on Snowflake |
| `S3ToSnowflakeOperator` | Loads a file from S3 into Snowflake |
| `HttpSensor` | Waits until an HTTP endpoint returns 200 |
| `EmptyOperator` | Does nothing — used as a start/end marker |

### Scheduler

The **Scheduler** is a background process that:
1. Reads all DAG files from the `dags/` folder
2. Decides which DAG runs are due based on the schedule
3. Submits tasks to the Executor for execution

The Scheduler does not run tasks itself — it only decides when and what to run.

### Executor

The **Executor** receives tasks from the Scheduler and runs them. Different executor types:

| Executor | How it runs tasks | Use when |
|---|---|---|
| `SequentialExecutor` | One task at a time, in the same process | Development / testing only |
| `LocalExecutor` | Multiple tasks in parallel using Python multiprocessing | Single machine, small scale |
| `CeleryExecutor` | Distributes tasks across multiple worker machines | Large scale, production |
| `KubernetesExecutor` | Each task gets its own Kubernetes pod | Cloud-native production |

Day 1 uses the `SequentialExecutor` (default for SQLite) or `LocalExecutor` (recommended even for local dev).

### Metadata Database

Airflow stores all state — DAG definitions, task run history, logs references, connections, variables — in a **relational database**. By default it uses **SQLite** (single file, only works with SequentialExecutor). Production setups use **Postgres** or **MySQL**.

### Web Server

The **Web Server** is the Airflow UI — a Flask application that reads from the Metadata Database and displays DAG status, task logs, run history, and connections.

### Worker

A **Worker** is a process that actually executes tasks. With `SequentialExecutor` and `LocalExecutor`, the Scheduler itself acts as the worker. With `CeleryExecutor`, workers are separate machines.

---

## Concept 3 — Airflow Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                     Your Machine (local dev)                │
│                                                             │
│  ┌────────────┐    reads DAG files    ┌──────────────────┐  │
│  │ Scheduler  │ ───────────────────▶  │   dags/ folder   │  │
│  │            │                       │  (Python files)  │  │
│  │  decides   │                       └──────────────────┘  │
│  │  what runs │                                             │
│  │  and when  │ ──── submits tasks ──▶ ┌──────────────┐    │
│  └────────────┘                        │   Executor   │    │
│                                        │  (runs tasks)│    │
│  ┌────────────┐    reads/writes        └──────────────┘    │
│  │ Web Server │ ◀──────────────────── ┌──────────────────┐  │
│  │  (UI on    │                       │  Metadata DB     │  │
│  │  port 8080)│ ──────────────────▶   │  (SQLite/Postgres│  │
│  └────────────┘                       │   task history,  │  │
│                                       │   connections)   │  │
│                                       └──────────────────┘  │
└─────────────────────────────────────────────────────────────┘
```

**Key flow:**
1. You put a `.py` DAG file in the `dags/` folder
2. The Scheduler picks it up (polls every ~30 seconds by default)
3. When the schedule is due, the Scheduler sends tasks to the Executor
4. The Executor runs the tasks and writes results to the Metadata DB
5. The Web Server reads the Metadata DB and displays status in the UI

---

## Concept 4 — Installation

> Jump to your OS: [Mac](#mac) · [Windows (WSL2)](#windows-wsl2)

---

### Mac

Mac is POSIX-based so Airflow installs directly — no VM or container needed.

**Step 1 — Install Python 3.10+**

```bash
# Check if Python is already installed
python3 --version

# If not, install via Homebrew
brew install python@3.11
```

**Step 2 — Create project folder and virtual environment**

```bash
mkdir -p ~/airflow-project
cd ~/airflow-project
python3 -m venv airflow-env
source airflow-env/bin/activate
# Prompt changes to: (airflow-env) user@mac:~$
```

**Step 3 — Set AIRFLOW_HOME**

```bash
export AIRFLOW_HOME=~/airflow-project/airflow-home

# Make it permanent
echo 'export AIRFLOW_HOME=~/airflow-project/airflow-home' >> ~/.zshrc
source ~/.zshrc
```

**Step 4 — Install Airflow**

```bash
AIRFLOW_VERSION=2.10.4
PYTHON_VERSION="$(python3 --version | cut -d ' ' -f 2 | cut -d '.' -f 1-2)"

pip install "apache-airflow==${AIRFLOW_VERSION}" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
```

Takes 3–5 minutes.

**Step 5 — Initialize the database**

```bash
airflow db migrate
```

**Step 6 — Create admin user**

```bash
airflow users create \
  --username admin --firstname Admin --lastname User \
  --role Admin --email admin@example.com --password admin
```

**Step 7 — Start Airflow (two terminals)**

Terminal 1:
```bash
source ~/airflow-project/airflow-env/bin/activate
export AIRFLOW_HOME=~/airflow-project/airflow-home
mkdir -p $AIRFLOW_HOME/dags
airflow scheduler
```

Terminal 2:
```bash
source ~/airflow-project/airflow-env/bin/activate
export AIRFLOW_HOME=~/airflow-project/airflow-home
airflow webserver --port 8080
```

Open `http://localhost:8080` → login `admin` / `admin`

---

### Windows (WSL2)

Airflow **does not run on native Windows** — it needs POSIX system calls (`fcntl`). The solution is WSL2: a real Linux kernel running inside Windows. Your Windows files remain accessible from inside WSL at `/mnt/c/`.

#### Part A — Install WSL2 + Ubuntu

**In PowerShell as Administrator:**

```powershell
# 1. Enable WSL (installs kernel, no distro yet)
wsl --install
```

> On most machines this also installs Ubuntu automatically and asks you to set a username/password on reboot. If that works, skip to Part B.

**If you get `Catastrophic failure / E_UNEXPECTED`** (common on corporate machines where Microsoft Store is restricted), install Ubuntu manually:

```powershell
# Download Ubuntu 22.04 directly — re-run if the connection drops, it will resume
Invoke-WebRequest -Uri "https://aka.ms/wslubuntu2204" `
  -OutFile "$env:USERPROFILE\Downloads\Ubuntu2204.appx" -UseBasicParsing

# Verify download is complete (~1065 MB)
Get-Item "$env:USERPROFILE\Downloads\Ubuntu2204.appx" | Select-Object Name, @{N='SizeMB';E={[math]::Round($_.Length/1MB,2)}}

# Install
Add-AppxPackage "$env:USERPROFILE\Downloads\Ubuntu2204.appx"
```

**Launch Ubuntu:**

```powershell
ubuntu2204
```

You will be logged in as root. Verify WSL is working:

```powershell
wsl --list --verbose
# Expected: Ubuntu-22.04   Running   2
```

#### Part B — Set up Python inside WSL

```bash
# Update package lists
apt update

# Install Python — use --fix-missing because some security mirror packages
# return 404 on fresh Ubuntu 22.04 installs (mirror sync lag)
apt install -y python3 python3-pip python3-venv --fix-missing
```

**If `python3.10-venv` fails with 404**, work around it:

```bash
# Create venv without ensurepip
python3 -m venv airflow-env --without-pip

# Activate
source airflow-env/bin/activate

# Install pip manually — -k bypasses SSL inspection on corporate networks
curl -k https://bootstrap.pypa.io/get-pip.py | python3
```

**If venv installs fine normally:**

```bash
cd /mnt/c/Users/hariom/Downloads/snowflake-dbt-airflow/airflow-project
python3 -m venv airflow-env
source airflow-env/bin/activate
```

#### Part C — Set AIRFLOW_HOME

```bash
export AIRFLOW_HOME=/mnt/c/Users/hariom/Downloads/snowflake-dbt-airflow/airflow-project/airflow-home

# Make it permanent across WSL sessions
echo 'export AIRFLOW_HOME=/mnt/c/Users/hariom/Downloads/snowflake-dbt-airflow/airflow-project/airflow-home' >> ~/.bashrc
```

#### Part D — Install Airflow

```bash
AIRFLOW_VERSION=2.10.4
PYTHON_VERSION="$(python3 --version | cut -d ' ' -f 2 | cut -d '.' -f 1-2)"

pip install "apache-airflow==${AIRFLOW_VERSION}" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
```

Takes 3–5 minutes.

#### Part E — Initialize DB and create user

```bash
airflow db migrate

airflow users create \
  --username admin --firstname Admin --lastname User \
  --role Admin --email admin@example.com --password admin
```

Credentials: `admin` / `admin`

#### Part F — Start Airflow (two WSL terminals)

Open WSL in PowerShell with `wsl`.

**Terminal 1 — Scheduler:**
```bash
source /mnt/c/Users/hariom/Downloads/snowflake-dbt-airflow/airflow-project/airflow-env/bin/activate
export AIRFLOW_HOME=/mnt/c/Users/hariom/Downloads/snowflake-dbt-airflow/airflow-project/airflow-home
mkdir -p $AIRFLOW_HOME/dags
airflow scheduler
```

**Terminal 2 — Webserver:**
```bash
source /mnt/c/Users/hariom/Downloads/snowflake-dbt-airflow/airflow-project/airflow-env/bin/activate
export AIRFLOW_HOME=/mnt/c/Users/hariom/Downloads/snowflake-dbt-airflow/airflow-project/airflow-home
airflow webserver --port 8080
```

Open in your **Windows browser**: `http://localhost:8080` → `admin` / `admin`

> WSL2 automatically forwards ports — `localhost:8080` in Windows browser connects to Airflow running in Ubuntu. No extra config needed.

#### Quick restart script (save once, use every time)

```bash
# Save as ~/start-airflow.sh inside WSL
cat > ~/start-airflow.sh << 'EOF'
#!/bin/bash
source /mnt/c/Users/hariom/Downloads/snowflake-dbt-airflow/airflow-project/airflow-env/bin/activate
export AIRFLOW_HOME=/mnt/c/Users/hariom/Downloads/snowflake-dbt-airflow/airflow-project/airflow-home
airflow scheduler &
airflow webserver --port 8080
EOF

chmod +x ~/start-airflow.sh
~/start-airflow.sh
```

#### Verify

```bash
airflow version        # Expected: 2.10.4
airflow dags list      # Expected: list of built-in example DAGs
```

---

## Concept 5 — Your First DAG

### Where to put DAG files

By default, Airflow looks for DAG files in `$AIRFLOW_HOME/dags/`. Create this folder:

```bash
mkdir -p $AIRFLOW_HOME/dags
```

### DAG file structure — the template

Every DAG file follows the same structure:

```python
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

# 1. Default arguments — applied to every task in the DAG
default_args = {
    'owner': 'data-team',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# 2. DAG definition — the pipeline itself
with DAG(
    dag_id='my_first_dag',          # unique name shown in the UI
    default_args=default_args,
    description='My first pipeline',
    schedule='@daily',              # when to run
    start_date=datetime(2024, 1, 1),
    catchup=False,                  # do not backfill missed runs
    tags=['example'],
) as dag:

    # 3. Tasks — units of work
    def say_hello():
        print("Hello from Airflow!")

    task_hello = PythonOperator(
        task_id='say_hello',
        python_callable=say_hello,
    )

    # 4. Dependencies — the order tasks run in
    task_hello   # only one task, nothing to chain
```

### Write the first real DAG

Create `$AIRFLOW_HOME/dags/day1_hello_pipeline.py`:

```python
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'data-team',
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

with DAG(
    dag_id='day1_hello_pipeline',
    default_args=default_args,
    description='First DAG — three tasks in sequence',
    schedule='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['day1', 'example'],
) as dag:

    def extract():
        print("Step 1: Extracting data from source...")
        print("Imagine this connects to an API or database.")
        return "extracted_data"

    def transform():
        print("Step 2: Transforming data...")
        print("Imagine this cleans and reshapes the extracted data.")

    def load():
        print("Step 3: Loading data to destination...")
        print("Imagine this writes to Snowflake or S3.")

    task_extract = PythonOperator(
        task_id='extract',
        python_callable=extract,
    )

    task_transform = PythonOperator(
        task_id='transform',
        python_callable=transform,
    )

    task_load = PythonOperator(
        task_id='load',
        python_callable=load,
    )

    task_notify = BashOperator(
        task_id='notify',
        bash_command='echo "Pipeline complete at $(date)"',
    )

    # Define execution order
    task_extract >> task_transform >> task_load >> task_notify
```

**What `>>` means:** The right-shift operator sets a dependency. `A >> B` means "B runs only after A succeeds." This is the most readable way to define task order in Airflow.

### The DAG will appear in the UI automatically

The Scheduler polls the `dags/` folder every 30 seconds. After saving the file:

1. Wait ~30 seconds
2. Refresh `http://localhost:8080`
3. You will see `day1_hello_pipeline` in the DAG list

### Understanding DAG parameters

| Parameter | Value | Meaning |
|---|---|---|
| `dag_id` | `'day1_hello_pipeline'` | Unique name for this DAG — shown in UI and used in CLI commands |
| `schedule` | `'@daily'` | Run once per day at midnight UTC |
| `start_date` | `datetime(2024, 1, 1)` | The earliest date this DAG can run for |
| `catchup=False` | — | Do NOT create runs for every day since `start_date`. Only run from now onward |
| `retries` | `1` | If a task fails, retry it once before marking it as failed |
| `retry_delay` | `timedelta(minutes=2)` | Wait 2 minutes before retrying |

### Schedule options

| Schedule string | When it runs |
|---|---|
| `'@daily'` | Once per day at midnight UTC |
| `'@hourly'` | Once per hour |
| `'@weekly'` | Once per week (Sunday midnight) |
| `'@monthly'` | First day of each month |
| `'@once'` | Exactly once, never repeats |
| `None` | Never scheduled — only runs when triggered manually |
| `'0 6 * * *'` | Cron syntax — 6:00 AM UTC every day |
| `'0 6 * * 1-5'` | 6:00 AM UTC, Monday–Friday only |

---

## Concept 6 — The Airflow UI

### DAG List View (`/dags`)

The home page shows all DAGs with:
- **Toggle (on/off)** — Paused DAGs do not run on schedule. New DAGs are paused by default
- **Schedule** — When the DAG is set to run
- **Last Run** — When it last ran and its result
- **Recent Tasks** — Color-coded squares for the last N task runs

**To run your DAG manually:** Toggle it ON, then click the ▶ (Trigger DAG) button.

### Grid View

Click a DAG name → Grid view shows a matrix of:
- **Rows** — Tasks in the DAG
- **Columns** — Each DAG run (one per scheduled interval or manual trigger)
- **Cell color** — Task status (green=success, red=failed, yellow=running, light gray=skipped)

This is the most useful view in production — you can see at a glance which tasks failed across all recent runs.

### Task Logs

Click any cell in Grid View → click **Log** to see the full stdout/stderr output of that task. This is where your `print()` statements and error tracebacks appear.

### Graph View

Click **Graph** tab → shows the DAG as a visual graph with arrows between tasks. For complex DAGs this is where you understand the full dependency structure.

---

## Concept 7 — Task States

Every task run has a **state** that tells you what happened:

| State | Color | Meaning |
|---|---|---|
| `success` | Green | Task ran and finished without error |
| `failed` | Red | Task raised an exception |
| `running` | Light green (pulsing) | Task is currently executing |
| `up_for_retry` | Orange | Task failed, waiting to retry |
| `skipped` | Pink/lavender | Task was skipped (e.g. by a branch condition) |
| `upstream_failed` | Orange-red | An upstream task failed, so this task never ran |
| `queued` | Light gray | Task is waiting for the Executor to pick it up |
| `scheduled` | Dark gray | Scheduler has decided this run is due |

**Most important for debugging:** `upstream_failed` — means the task itself was fine, but something it depends on broke. Always fix the root failure first.

---

## Concept 8 — CLI Commands

You can control Airflow entirely from the command line without the UI:

```bash
# List all DAGs
airflow dags list

# Trigger a DAG run manually
airflow dags trigger day1_hello_pipeline

# Check DAG run status
airflow dags list-runs --dag-id day1_hello_pipeline

# Test a single task without recording it in the DB (great for development)
airflow tasks test day1_hello_pipeline extract 2024-01-01

# List all tasks in a DAG
airflow tasks list day1_hello_pipeline

# Pause a DAG (stops scheduled runs)
airflow dags pause day1_hello_pipeline

# Unpause a DAG
airflow dags unpause day1_hello_pipeline

# Delete a DAG and all its run history
airflow dags delete day1_hello_pipeline
```

> **`airflow tasks test` is the most useful development command.** It runs a single task immediately, prints the logs to your terminal, but does NOT record the run in the database — so it does not affect the UI or run history. Use it every time you write a new task to verify it works before triggering the full DAG.

---

## Final File Structure After Day 1

```
# Windows project folder (edit DAG files here in VS Code)
C:\Users\hariom\Downloads\snowflake-dbt-airflow\airflow-project\
├── airflow-env\             ← Python virtualenv (created with --without-pip workaround)
└── airflow-home\            ← AIRFLOW_HOME
    ├── airflow.cfg          ← main config (auto-generated by airflow db migrate)
    ├── airflow.db           ← SQLite metadata database (dev only)
    ├── logs\                ← task execution logs
    │   └── scheduler\
    └── dags\
        └── day1_hello_pipeline.py

# Same paths from inside WSL (via /mnt/c/ mount)
/mnt/c/Users/hariom/Downloads/snowflake-dbt-airflow/airflow-project/
├── airflow-env/
└── airflow-home/
    ├── airflow.cfg
    ├── airflow.db
    ├── logs/
    └── dags/
```

> **Workflow tip:** Edit DAG files in VS Code on Windows — they live in `airflow-project\airflow-home\dags\`. WSL sees the same files instantly via `/mnt/c/`. The Scheduler picks up changes within ~30 seconds.

---

## End-to-End Run — Day 1

> All commands below run inside the **WSL / Ubuntu terminal** (`wsl` in PowerShell, or search "Ubuntu 22.04" in Start menu).

```bash
# 0. Open WSL
wsl   # run this in any PowerShell window

# 1. Activate venv and set AIRFLOW_HOME (required every new terminal session)
source /mnt/c/Users/hariom/Downloads/snowflake-dbt-airflow/airflow-project/airflow-env/bin/activate
export AIRFLOW_HOME=/mnt/c/Users/hariom/Downloads/snowflake-dbt-airflow/airflow-project/airflow-home

# 2. Start Scheduler (Terminal 1)
mkdir -p $AIRFLOW_HOME/dags
airflow scheduler

# 3. Open a second WSL terminal and start Webserver
wsl   # in a new PowerShell tab
source /mnt/c/Users/hariom/Downloads/snowflake-dbt-airflow/airflow-project/airflow-env/bin/activate
export AIRFLOW_HOME=/mnt/c/Users/hariom/Downloads/snowflake-dbt-airflow/airflow-project/airflow-home
airflow webserver --port 8080

# 4. Open in Windows browser
# http://localhost:8080   →  admin / admin

# 5. Test a single task from CLI — does not record in DB (great for dev)
airflow tasks test day1_hello_pipeline extract 2024-01-01

# 6. Trigger the full DAG manually
airflow dags unpause day1_hello_pipeline
airflow dags trigger day1_hello_pipeline

# 7. Watch it run at http://localhost:8080
#    Click day1_hello_pipeline → Grid → see green squares appear
```

### Quick restart script

Save this as `~/start-airflow.sh` so you don't need to remember paths each time:

```bash
#!/bin/bash
VENV=/mnt/c/Users/hariom/Downloads/snowflake-dbt-airflow/airflow-project/airflow-env
export AIRFLOW_HOME=/mnt/c/Users/hariom/Downloads/snowflake-dbt-airflow/airflow-project/airflow-home

source $VENV/bin/activate

echo "Starting Airflow Scheduler in background..."
airflow scheduler &

echo "Starting Airflow Webserver on port 8080..."
airflow webserver --port 8080
```

```bash
chmod +x ~/start-airflow.sh
~/start-airflow.sh
```

---

## Summary

| Concept | Key takeaway |
|---|---|
| Airflow's role | Orchestrator — decides WHEN and in WHAT ORDER other tools run |
| DAG | Python file defining tasks and their dependencies |
| Operator | Defines WHAT a task does (`PythonOperator`, `BashOperator`, etc.) |
| Scheduler | Background process that decides which tasks are due and submits them |
| Executor | Runs the tasks submitted by the Scheduler |
| Metadata DB | Stores all DAG/task run history, connections, variables |
| `>>` operator | Sets task dependency — `A >> B` means B runs after A succeeds |
| `schedule` | When the DAG runs — cron expression or shorthand like `@daily` |
| `catchup=False` | Do not create runs for every missed day since `start_date` |
| `start_date` | Earliest date the DAG is eligible to run for |
| `airflow tasks test` | Run one task immediately from CLI — does not record in DB |
| Task states | `success`, `failed`, `upstream_failed`, `up_for_retry`, `skipped` |
