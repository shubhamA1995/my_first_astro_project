# Import DAG from the Airflow 3 Task SDK (Airflow 3 replaces "from airflow import DAG")
from airflow.sdk import DAG
 
# PythonOperator runs a normal Python function as a task
# In Airflow 3 the core operators live in the "standard" provider
from airflow.providers.standard.operators.python import PythonOperator
 
# datetime is used to tell Airflow from which date the DAG may run
from datetime import datetime
 
 
# -----------------------------
# Step 1: Define the Python function the task will run
# -----------------------------
def hello_astro():
    # Anything printed here appears in the task log in the Airflow UI
    print("Hello from Astronomer + Airflow 🚀")
 
 
# -----------------------------
# Step 2: Define the DAG (Workflow)
# -----------------------------
with DAG(
    dag_id="first_astro_dag",         # Unique name shown in the Airflow UI
    start_date=datetime(2024, 1, 1),  # First date the DAG is allowed to run
    schedule="@daily",                # Once a day (Airflow 3 removed "schedule_interval")
    catchup=False,                    # Do NOT create runs for missed days since start_date
    default_args={"retries": 2},      # Retry a failed task twice before marking it failed
    tags=["astronomer", "beginner"],  # Labels used to filter DAGs in the UI
) as dag:
 
    # -----------------------------
    # Step 3: Define the task
    # -----------------------------
    hello_task = PythonOperator(
        task_id="hello_astro_task",      # Unique task name inside this DAG
        python_callable=hello_astro,     # The Python function to run
    )
 
    # Only one task, so there are no dependencies to define
    hello_task
