import os
import pendulum
from airflow.models.dag import DAG
from airflow.providers.google.cloud.operators.dataform import (
    DataformCreateCompilationResultOperator,
    DataformCreateWorkflowInvocationOperator,
)

# GCP Constants
PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "binggang-lab")
REGION = "us-east4"
REPOSITORY_ID = "c029ce7a-38e6-471a-863a-936349174d93"
WORKSPACE_ID = "default"
# TODO: Replace with your actual Service Account email. This service account will execute the Dataform job.
# Example: "your-service-account@your-project-id.iam.gserviceaccount.com"
SERVICE_ACCOUNT = "composer@binggang-lab.iam.gserviceaccount.com"

DAG_ID = "dataform_pipeline_test"

with DAG(
    dag_id=DAG_ID,
    schedule=None,
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    tags=["dataform", "gcp", "owner:admin@binggangwo.altostrat.com"],
) as dag:

    create_compilation_result = DataformCreateCompilationResultOperator(
        task_id="create_compilation_result",
        project_id=PROJECT_ID,
        region=REGION,
        repository_id=REPOSITORY_ID,
        compilation_result={
             "workspace": (
                 f"projects/{PROJECT_ID}/locations/{REGION}/repositories/{REPOSITORY_ID}/"
                 f"workspaces/{WORKSPACE_ID}"
             ),
             # Example of passing arguments (vars) during compilation:
             # "code_compilation_config": {
             #    "vars": {
             #        "execution_date": "{{ ds }}", # Airflow macro example
             #        "my_custom_var": "value",
             #    }
             # }
        },
    )

    create_workflow_invocation = DataformCreateWorkflowInvocationOperator(
        task_id="create_workflow_invocation",
        project_id=PROJECT_ID,
        region=REGION,
        repository_id=REPOSITORY_ID,
        workflow_invocation={
            "compilation_result": "{{ task_instance.xcom_pull('create_compilation_result')['name'] }}",
            "invocation_config": {
                # This tells Dataform to run the SQL operations as this specific service account
                "service_account": SERVICE_ACCOUNT
            }
        },
    )

    create_compilation_result >> create_workflow_invocation
