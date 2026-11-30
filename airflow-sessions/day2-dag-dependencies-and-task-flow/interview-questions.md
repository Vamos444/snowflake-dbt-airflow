# Day 2 — Interview Questions: Writing DAGs and Scheduling

> 15 questions. Difficulty: (Warm-up) → (Conceptual) → (Scenario) → (Tricky)

---

**Q1 (Warm-up)** — What are the four parts every Airflow DAG file must have? List them in order.

**Q2 (Warm-up)** — What does `default_args` do in a DAG file? Name three keys you can put in it and what each one controls.

**Q3 (Warm-up)** — What does `task_a >> task_b` mean? Write the dependency chain for four tasks — `extract`, `transform`, `load`, `notify` — where each runs after the previous one.

**Q4 (Warm-up)** — Write the dependency expression for this graph:
```
extract → transform → load_snowflake ─┐
                                       ├→ notify
                    → load_s3        ─┘
```

**Q5 (Conceptual)** — What is `catchup` and why should you almost always set it to `False`? What happens if you set `catchup=True` with `start_date=datetime(2023, 1, 1)` and you unpause the DAG today?

**Q6 (Conceptual)** — Explain the difference between `schedule='@daily'` and `schedule='0 6 * * *'`. When would you use cron syntax over the shorthand?

**Q7 (Warm-up)** — Translate these cron expressions into plain English:
- `0 6 * * *`
- `0 6 * * 1-5`
- `0 */4 * * *`
- `30 8 1 * *`

**Q8 (Scenario)** — You save a new DAG file to the dags folder. After 10 seconds you check the UI and it is not there. After 60 seconds it still is not there. What are the two most likely causes and how do you diagnose each?

**Q9 (Scenario)** — You have this dependency: `task_a >> [task_b, task_c] >> task_d`. Task B fails. What happens to task C and task D? Are they affected?

**Q10 (Conceptual)** — What is the difference between `airflow dags trigger` and `airflow dags unpause`? Can a DAG run on its schedule without being unpaused?

**Q11 (Scenario)** — A colleague writes a DAG with `schedule='@daily'` and `start_date=datetime(2024, 1, 1)`. They expect it to run at midnight every day. On Jan 1 at 11:59 PM they enable the DAG. When does the first scheduled run actually execute and what `execution_date` does it get?

**Q12 (Conceptual)** — What is `airflow tasks test` and what are two reasons you should use it during development instead of always triggering the full DAG?

**Q13 (Scenario)** — You trigger a DAG run. In the Grid View you see `extract` is green, `transform` is red, `load` and `notify` are orange-red. What does each colour mean? What do you do next?

**Q14 (Tricky)** — What is wrong with this DAG and what will happen at runtime?

```python
with DAG(
    dag_id='my_dag',
    schedule='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
) as dag:

    def process():
        print("processing")

    for i in range(3):
        PythonOperator(
            task_id='process',        # <-- same task_id for all three
            python_callable=process,
        )
```

**Q15 (Tricky)** — You have two DAGs: DAG A runs at `0 5 * * *` and DAG B runs at `0 6 * * *`. DAG B depends on DAG A finishing successfully first. How do you enforce this dependency in Airflow?
