# ---- Imports ----
# dag and task decorators come from the Airflow 3 Task SDK
from airflow.sdk import dag, task
# pendulum gives timezone-aware dates
import pendulum
# timedelta is used for the retry delay
from datetime import timedelta
 
 
# ---- Step 1: Define the DAG ----
@dag(
    dag_id="taskflow_etl",                       # unique name shown in the UI
    schedule="@daily",                           # run once a day
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,                               # do not back-fill old runs
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["concepts"],
)
def taskflow_etl():
 
    # ---- Step 2: Extract - the return value is pushed to XCom ----
    @task
    def extract():
        return [{"city": "Pune", "temp_c": 31}, {"city": "Delhi", "temp_c": 38}]
 
    # ---- Step 3: Transform - receives extract's output from XCom ----
    @task
    def transform(rows):
        return [{**r, "temp_f": round(r["temp_c"] * 9 / 5 + 32, 1)} for r in rows]
 
    # ---- Step 4: Load - print instead of writing to a database ----
    @task
    def load(rows):
        for r in rows:
            print(f"Loading {r}")
 
    # ---- Step 5: Calling the tasks sets the order extract >> transform >> load ----
    load(transform(extract()))
 
 
# Calling the function registers the DAG
taskflow_etl()
