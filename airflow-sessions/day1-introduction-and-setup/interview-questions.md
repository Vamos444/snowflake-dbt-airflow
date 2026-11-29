# Day 1 — Interview Questions: Airflow Introduction and Setup

> 16 questions. Difficulty: (Warm-up) → (Conceptual) → (Scenario) → (Tricky)

---

**Q1 (Warm-up)** — What is Apache Airflow and what problem does it solve? In one sentence, describe what Airflow does that a cron job cannot.

**Q2 (Warm-up)** — What does DAG stand for? What do "Directed" and "Acyclic" mean in this context, and why does "Acyclic" matter?

**Q3 (Warm-up)** — What is the difference between a DAG, a Task, and an Operator in Airflow? Give a one-line definition of each.

**Q4 (Conceptual)** — Name the five core components of Airflow's architecture. For each one, describe its role in one sentence.

**Q5 (Conceptual)** — What is the difference between the Scheduler and the Executor? Which one actually runs the task code?

**Q6 (Warm-up)** — What does the `>>` operator do in an Airflow DAG file? Write the dependency chain for three tasks: `extract`, `transform`, `load` where each runs after the previous one.

**Q7 (Conceptual)** — What is `catchup` in a DAG definition? If `start_date=datetime(2024, 1, 1)` and today is 2024-12-01 and `catchup=True`, what happens when you unpause the DAG for the first time?

**Q8 (Scenario)** — You write a new DAG file and save it to the `dags/` folder. You open the Airflow UI immediately and the DAG is not there. What is the most likely reason and how long do you wait?

**Q9 (Conceptual)** — What is `airflow tasks test` and how is it different from triggering the full DAG? When would you use it?

**Q10 (Scenario)** — You trigger a DAG with four tasks: `A >> B >> C >> D`. Task B fails. What states will tasks C and D be in, and why?

**Q11 (Warm-up)** — What does `retries=2` and `retry_delay=timedelta(minutes=5)` in `default_args` mean? Walk through what happens when a task fails.

**Q12 (Conceptual)** — What is the Airflow Metadata Database? What does it store? What database does Airflow use by default and why is it not suitable for production?

**Q13 (Scenario)** — A colleague says "I'll schedule this pipeline with `schedule='@daily'` and `start_date=datetime(2024, 6, 1)`". Today is 2024-06-01. When will the first DAG run actually execute?

**Q14 (Conceptual)** — What is the difference between `SequentialExecutor` and `LocalExecutor`? Which should you use for local development and why?

**Q15 (Tricky)** — You have a DAG with `schedule='@daily'` and `start_date=datetime(2024, 1, 1)` and `catchup=False`. You trigger it manually on 2024-06-15. What `execution_date` (logical date) does Airflow assign to this run?

**Q16 (Tricky)** — What is wrong with this DAG definition, and what happens when Airflow tries to load it?

```python
with DAG(
    dag_id='broken_dag',
    schedule='@daily',
    start_date=datetime.now(),   # <-- this line
    catchup=False,
) as dag:
    ...
```
