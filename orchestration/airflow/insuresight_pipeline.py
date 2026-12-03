
from datetime import datetime, timedelta
import os
import time
import requests

import time
import requests

from airflow.models import Variable

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator

from azure.identity import AzureCliCredential


default_args = {
    "owner": "insuresight",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
}


def get_azure_token():
    credential = AzureCliCredential()
    return credential.get_token(
        "https://management.azure.com/.default"
    ).token


def trigger_adf_pipeline():

    subscription_id = os.environ["AZURE_SUBSCRIPTION_ID"]
    resource_group = os.environ["AZURE_RESOURCE_GROUP"]
    factory_name = os.environ["ADF_FACTORY_NAME"]

    pipeline_name = "PL_InsureSight_Incremental_Full_Load"

    token = get_azure_token()

    url = (
        f"https://management.azure.com/subscriptions/"
        f"{subscription_id}/resourceGroups/{resource_group}/"
        f"providers/Microsoft.DataFactory/factories/"
        f"{factory_name}/pipelines/{pipeline_name}/createRun"
        f"?api-version=2018-06-01"
    )

    response = requests.post(
        url,
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        },
        json={},
        timeout=60,
    )

    response.raise_for_status()

    run_id = response.json()["runId"]

    print(f"ADF pipeline submitted. Run ID: {run_id}")

    return run_id


def monitor_adf_pipeline(**context):

    subscription_id = os.environ["AZURE_SUBSCRIPTION_ID"]
    resource_group = os.environ["AZURE_RESOURCE_GROUP"]
    factory_name = os.environ["ADF_FACTORY_NAME"]

    run_id = context["ti"].xcom_pull(
        task_ids="trigger_adf"
    )

    token = get_azure_token()

    url = (
        f"https://management.azure.com/subscriptions/"
        f"{subscription_id}/resourceGroups/{resource_group}/"
        f"providers/Microsoft.DataFactory/factories/"
        f"{factory_name}/pipelineruns/{run_id}"
        f"?api-version=2018-06-01"
    )

    for attempt in range(60):

        response = requests.get(
            url,
            headers={
                "Authorization": f"Bearer {token}"
            },
            timeout=60,
        )

        response.raise_for_status()

        status = response.json()["status"]

        print(f"ADF pipeline status: {status}")

        if status == "Succeeded":
            print("ADF ingestion completed successfully.")
            return

        if status in ["Failed", "Cancelled"]:
            raise RuntimeError(
                f"ADF pipeline finished with status: {status}"
            )

        time.sleep(30)

    raise TimeoutError("ADF pipeline monitoring timed out.")


def submit_databricks_run(**context):

    host = Variable.get("DATABRICKS_HOST").rstrip("/")
    token = Variable.get("DATABRICKS_TOKEN")

    url = f"{host}/api/2.2/jobs/runs/submit"

    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }

    payload = {
        "run_name": "InsureSight_Project1_Airflow_Run",
        "tasks": [
            {
                "task_key": "insuresight_project1",
                "notebook_task": {
                    "notebook_path": "/Workspace/Users/roopakkumarb24@gmail.com/Project-1.ipynb",
                    "source": "WORKSPACE"
                }
            }
        ]
    }

    response = requests.post(
        url,
        headers=headers,
        json=payload,
        timeout=60
    )

    response.raise_for_status()

    run_id = response.json()["run_id"]

    context["ti"].xcom_push(
        key="databricks_run_id",
        value=run_id
    )

    print(f"Databricks run submitted. Run ID: {run_id}")


def monitor_databricks_run(**context):

    host = Variable.get("DATABRICKS_HOST").rstrip("/")
    token = Variable.get("DATABRICKS_TOKEN")

    run_id = context["ti"].xcom_pull(
        task_ids="trigger_databricks",
        key="databricks_run_id"
    )

    url = f"{host}/api/2.2/jobs/runs/get"

    headers = {
        "Authorization": f"Bearer {token}"
    }

    for attempt in range(60):

        response = requests.get(
            url,
            headers=headers,
            params={"run_id": run_id},
            timeout=60
        )

        response.raise_for_status()

        run = response.json()
        state = run.get("state", {})

        lifecycle = state.get("life_cycle_state")
        result = state.get("result_state")

        print(
            f"Databricks run: {run_id} | "
            f"Lifecycle: {lifecycle} | Result: {result}"
        )

        if lifecycle == "TERMINATED":
            if result == "SUCCESS":
                print("Databricks notebook completed successfully.")
                return

            raise Exception(
                f"Databricks notebook failed: {state}"
            )

        if lifecycle in ["INTERNAL_ERROR", "SKIPPED"]:
            raise Exception(f"Databricks execution error: {state}")

        time.sleep(30)

    raise TimeoutError("Databricks execution exceeded 30 minutes.")

def submit_streaming_databricks_run(**context):

    host = Variable.get("DATABRICKS_HOST").rstrip("/")
    token = Variable.get("DATABRICKS_TOKEN")

    notebook_path = Variable.get(
        "DATABRICKS_STREAMING_NOTEBOOK_PATH"
    )

    url = f"{host}/api/2.2/jobs/runs/submit"

    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }

    payload = {
        "run_name": "InsureSight_Streaming_Airflow_Run",
        "tasks": [
            {
                "task_key": "insuresight_streaming",
                "notebook_task": {
                    "notebook_path": notebook_path,
                    "source": "WORKSPACE"
                }
            }
        ]
    }

    response = requests.post(
        url,
        headers=headers,
        json=payload,
        timeout=60
    )

    response.raise_for_status()

    run_id = response.json()["run_id"]

    context["ti"].xcom_push(
        key="streaming_run_id",
        value=run_id
    )

    print(f"Streaming Databricks run submitted: {run_id}")

def monitor_streaming_databricks_run(**context):

    host = Variable.get("DATABRICKS_HOST").rstrip("/")
    token = Variable.get("DATABRICKS_TOKEN")

    run_id = context["ti"].xcom_pull(
        task_ids="trigger_streaming_databricks",
        key="streaming_run_id"
    )

    url = f"{host}/api/2.2/jobs/runs/get"

    headers = {
        "Authorization": f"Bearer {token}"
    }

    for attempt in range(60):

        response = requests.get(
            url,
            headers=headers,
            params={"run_id": run_id},
            timeout=60
        )

        response.raise_for_status()

        run = response.json()
        state = run.get("state", {})

        lifecycle = state.get("life_cycle_state")
        result = state.get("result_state")

        print(
            f"Streaming Databricks run: {run_id} | "
            f"Lifecycle: {lifecycle} | Result: {result}"
        )

        if lifecycle == "TERMINATED":

            if result == "SUCCESS":
                print("Streaming pipeline completed successfully.")
                return

            raise RuntimeError(
                f"Streaming notebook failed: {state}"
            )

        if lifecycle in ["INTERNAL_ERROR", "SKIPPED"]:
            raise RuntimeError(
                f"Streaming execution error: {state}"
            )

        time.sleep(30)

    raise TimeoutError(
        "Streaming Databricks execution exceeded 30 minutes."
    )

with DAG(
    dag_id="insuresight_end_to_end_pipeline",
    default_args=default_args,
    description="InsureSight end-to-end data engineering workflow",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["insuresight", "data-engineering"],
) as dag:

    start = EmptyOperator(
        task_id="start"
    )

    trigger_adf = PythonOperator(
        task_id="trigger_adf",
        python_callable=trigger_adf_pipeline,
    )

    monitor_adf = PythonOperator(
        task_id="monitor_adf",
        python_callable=monitor_adf_pipeline,
    )

    trigger_databricks_task = PythonOperator(
        task_id="trigger_databricks",
        python_callable=submit_databricks_run,
    )

    monitor_databricks_task = PythonOperator(
        task_id="monitor_databricks",
        python_callable=monitor_databricks_run,
    )

    trigger_streaming_task = PythonOperator(
        task_id="trigger_streaming_databricks",
        python_callable=submit_streaming_databricks_run,
    )

    monitor_streaming_task = PythonOperator(
        task_id="monitor_streaming_databricks",
        python_callable=monitor_streaming_databricks_run,
    )

    finish = EmptyOperator(
        task_id="finish"
    )

    start >> trigger_adf >> monitor_adf \
        >> trigger_databricks_task \
        >> monitor_databricks_task \
        >> trigger_streaming_task \
        >> monitor_streaming_task \
        >> finish
