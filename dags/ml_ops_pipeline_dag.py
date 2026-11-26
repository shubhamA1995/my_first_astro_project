# Import the DAG class from the Airflow 3 Task SDK
# DAG = Directed Acyclic Graph, which defines a workflow in Airflow
from airflow.sdk import DAG
 
# Import PythonOperator, which allows us to run Python functions as tasks
from airflow.providers.standard.operators.python import PythonOperator
 
# Import datetime to define when the DAG should start running
from datetime import datetime
 
 
# -----------------------------
# Step 1: Define Python functions
# Each function represents one task in the pipeline
# -----------------------------
 
def business_requirement():
    # This function simulates data preprocessing
    # In real projects, this could clean data, remove nulls, scale features, etc.
    print("understand the problem...")
 
def data_collection():
    # This function simulates model training
    # In real projects, this could train an ML model using scikit-learn, TensorFlow, etc.
    print("Gather data from multiple sources...")
 
def EDA():
    # This function simulates model evaluation
    # In real projects, this could calculate accuracy, precision, recall, etc.
    print("understand the data pattern and insight...")
    
def Data_preprocessing():
    # This function simulates model evaluation
    # In real projects, this could calculate accuracy, precision, recall, etc.
    print("Clean,Trasform,Handle missing value...")

def Feature_Engineering():
    # This function simulates model evaluation
    # In real projects, this could calculate accuracy, precision, recall, etc.
    print("Create & Select valuable feature...")

def Model_Training():
    # This function simulates model evaluation
    # In real projects, this could calculate accuracy, precision, recall, etc.
    print("Train ML models...")
    
def Model_Evaluation_Training():
    # This function simulates model evaluation
    # In real projects, this could calculate accuracy, precision, recall, etc.
    print("Check the performance using matrics...")

def Model_Package_Register():
    # This function simulates model evaluation
    # In real projects, this could calculate accuracy, precision, recall, etc.
    print("package model and store in registery...")

def Model_Deploy():
    # This function simulates model evaluation
    # In real projects, this could calculate accuracy, precision, recall, etc.
    print("Deploy the model...")

def Model_Monitor():
    # This function simulates model evaluation
    # In real projects, this could calculate accuracy, precision, recall, etc.
    print("Monitor the model...")

def Model_retrain():
    # This function simulates model evaluation
    # In real projects, this could calculate accuracy, precision, recall, etc.
    print("Retraining the model...")
 
# -----------------------------
# Step 2: Define the DAG (Workflow)
# -----------------------------
# dag_id: Unique name of the DAG in Airflow UI
# start_date: Date from which the DAG is allowed to run
# schedule: How often the DAG should run (@weekly means once every week)
# catchup=False: Do NOT run past missed schedules (no backfilling)
# -----------------------------
 
with DAG(
    dag_id="ml_ops_pipeline_dag",
    start_date=datetime(2024, 1, 1),
    schedule="@weekly",
    catchup=False,
    default_args={"retries": 2},
    tags=["mlops", "beginner"],
) as dag:
 
    # -----------------------------
    # Step 3: Define tasks using PythonOperator
    # Each task runs one Python function
    # -----------------------------
 
    # Task 1: business_requirement
    businessrequirement = PythonOperator(
        task_id="collecting_business_req",        # Unique task name in Airflow UI
        python_callable=business_requirement,  # Python function to execute
    )
 
    # Task 2: data_collection
    datacollection= PythonOperator(
        task_id="data_collection_task",
        python_callable=data_collection,
    )
 
    # Task 3: EDA
    explore = PythonOperator(
        task_id="EDA_task",
        python_callable=EDA,
    )
    
    # Task 4: Data_preprocessing
    Datapreprocessing = PythonOperator(
        task_id="Data_preprocessing_task",
        python_callable=Data_preprocessing,
    )
    
    # Task 5: Feature_Engineering
    FeatureEngineering= PythonOperator(
        task_id="Feature_Engineering_task",
        python_callable=Feature_Engineering,
    )
    
    # Task 6: Model_Training
    ModelTraining = PythonOperator(
        task_id="Model_Training_task",
        python_callable=Model_Training,
    )
    
    # Task 7: Model_Evaluation_Training
    ModelEvaluationTraining= PythonOperator(
        task_id="Model_Evaluation_Training_task",
        python_callable=Model_Evaluation_Training,
    )
    
    # Task 8: Model_Package_Register
    ModelPackageRegister = PythonOperator(
        task_id="Model_Package_Register_task",
        python_callable=Model_Package_Register,
    )
    
    # Task 9: Model_Deploy
    ModelDeploy = PythonOperator(
        task_id="Deploy_task",
        python_callable=Model_Deploy,
    )
    
    # Task 10: Model_Monitor
    ModelMonitor = PythonOperator(
        task_id="Model_Monitor_task",
        python_callable=Model_Monitor,
    )
                
    # Task 11: Model_retrain
    Modelretrain = PythonOperator(
        task_id="Model_retrain_task",
        python_callable=Model_retrain,
    )
    # -----------------------------
    # Step 4: Define task dependencies (order of execution)
    # -----------------------------
    # preprocess_task runs first, then train_task, then evaluate_task
    # Graphically: businessrequirement >> datacollection >> explore >> Datapreprocessing >> FeatureEngineering >> ModelTraining >> ModelEvaluationTraining >> ModelPackageRegister >> Deploy >> ModelMonitor >> Modelretrain
    # -----------------------------
    businessrequirement >> datacollection >> explore >> Datapreprocessing >> FeatureEngineering >> ModelTraining >> ModelEvaluationTraining >> ModelPackageRegister >> ModelDeploy >> ModelMonitor >> Modelretrain
