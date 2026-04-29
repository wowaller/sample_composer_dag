
from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow.models.dag import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocCreateClusterOperator,
    DataprocDeleteClusterOperator,
    DataprocSubmitJobOperator,
    ClusterGenerator,
)
from airflow.utils.trigger_rule import TriggerRule
from google.api_core.retry import Retry

# Environment Configuration
# ENV_ID = os.environ.get("SYSTEM_TESTS_ENV_ID", "dev")
DAG_ID = "test-etl-pipeline"
PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "binggang-lab")
CLUSTER_NAME = "cluster-airflow"  # Ensure cluster name is within length limits
REGION = "us-east4"
BUCKET_NAME = "bwo-lab"
JOB_NAME = "test_airflow_sparksql"

# Dataproc Cluster Configuration
# CLUSTER_CONFIG = {
#     "master_config": {
#         "num_instances": 1,
#         "machine_type_uri": "n4-standard-4",
#         "disk_config": {"boot_disk_type": "hyperdisk-balanced", "boot_disk_size_gb": 100},
#     },
#     "worker_config": {
#         "num_instances": 2,
#         "machine_type_uri": "n4-standard-4",
#         "disk_config": {"boot_disk_type": "hyperdisk-balanced", "boot_disk_size_gb": 100},
#     },
#     "software_config": {
#         "image_version": "2.1-debian11",
#         "properties": {
#             "spark:spark.sql.adaptive.enabled": "true",
#             "spark:spark.sql.adaptive.coalescePartitions.enabled": "true",
#             "spark:spark.sql.adaptive.skewJoin.enabled": "true",
#         },
#     },
# }

CLUSTER_CONFIG = ClusterGenerator(
    project_id=PROJECT_ID,
    region=REGION,
    master_machine_type="n4-standard-4",
    master_disk_type="hyperdisk-balanced",
    master_disk_size=100,
    worker_machine_type="n4-standard-4",
    worker_disk_type="hyperdisk-balanced",
    worker_disk_size=100,
    num_workers=2,
    storage_bucket=BUCKET_NAME,
    internal_ip_only=True,
    subnetwork_uri=f"projects/{PROJECT_ID}/regions/{REGION}/subnetworks/local-lab-east4",
    image_version="2.1-debian11",
    properties={
        "spark:spark.sql.adaptive.enabled": "true",
        "spark:spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark:spark.sql.adaptive.skewJoin.enabled": "true",
    },
    auto_delete_ttl=3600
).make()

# Spark SQL queries
SPARK_SQL_QUERIES = [
    f"CREATE DATABASE IF NOT EXISTS sftool_dwd LOCATION 'gs://{BUCKET_NAME}/dwd/';",
    "USE sftool_dwd;",
    """
    CREATE TABLE IF NOT EXISTS `sftool_dwd`.`cshs_agent_no_relation_dwd` (
        id BIGINT,
        waybill_no STRING,
        agent_order_no STRING
    )
    PARTITIONED BY (inc_day STRING)
    STORED AS PARQUET;
    """,
    # "MSCK REPAIR TABLE `sftool_ods`.`cshs_agent_no_relation_gcs`;",
    # """
    # INSERT INTO TABLE `sftool_dwd`.`cshs_agent_no_relation_dwd` PARTITION (inc_day='{{ ds_nodash }}')
    # SELECT
    #     id,
    #     waybill_no,
    #     agent_order_no
    # FROM `sftool_ods`.`cshs_agent_no_relation_gcs`
    # WHERE inc_day = '{{ ds_nodash }}';
    # """,
]

# Dataproc Job Configuration
SPARK_SQL_JOB = {
    "reference": {"project_id": PROJECT_ID, "job_id": f"{JOB_NAME}_{{{{ ts_nodash }}}}"},
    "placement": {"cluster_name": CLUSTER_NAME},
    "spark_sql_job": {"query_list": {"queries": SPARK_SQL_QUERIES}},
}



def validate_etl_execution(**kwargs):
    """Validate ETL execution results."""
    execution_date = kwargs["execution_date"]
    inc_day = execution_date.strftime("%Y%m%d")
    print("✅ ETL task finished successfully.")
    print(f"📅 Processing Date: {inc_day}")
    print(f"🏷️ Cluster Name: {CLUSTER_NAME}")
    print(f"🌐 Project ID: {PROJECT_ID}")
    print(f"📍 Region: {REGION}")


def handle_etl_failure(context):
    """Handle ETL failure."""
    task_instance = context["task_instance"]
    exception = context.get("exception")
    error_message = f"❌ ETL task failed: Task {task_instance.task_id} failed."
    if exception:
        error_message += f" Error: {exception}"
    print(error_message)


# Default arguments for the DAG
default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email": ["data-team@company.com"],
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2024, 1, 1),
    "on_failure_callback": handle_etl_failure,
}

# Define the DAG
with DAG(
    dag_id=DAG_ID,
    default_args=default_args,
    description="SFTOOL DWD layer ETL pipeline: Process courier agent relationship data from ODS to DWD.",
    schedule_interval="0 3 * * *",  # Run daily at 3:00 AM
    catchup=False,
    tags=["dataproc", "spark-sql", "etl", "dwd", "sftool"],
    max_active_runs=1,
) as dag:
    # Start task
    start = EmptyOperator(task_id="start")

    # Create Dataproc cluster
    # create_cluster = DataprocCreateClusterOperator(
    #     task_id="create_cluster",
    #     project_id=PROJECT_ID,
    #     cluster_config=CLUSTER_CONFIG,
    #     region=REGION,
    #     cluster_name=CLUSTER_NAME,
    #     retry=Retry(maximum=3, initial=10.0, multiplier=1.0),
    #     use_if_exists=True,
    # )

    # Execute Spark SQL job
    execute_spark_sql = DataprocSubmitJobOperator(
        task_id="execute_spark_sql",
        project_id=PROJECT_ID,
        region=REGION,
        job=SPARK_SQL_JOB,
        # job={
        #     "reference": {"project_id": PROJECT_ID, "job_id": f"{JOB_NAME}_{{{{ ts_nodash }}}}"},
        #     "placement": {"cluster_name": CLUSTER_NAME},
        #     "spark_sql_job": {"query_list": {"queries": SPARK_SQL_QUERIES}},
        # }
    )

    # Validate execution results
    validate_execution = PythonOperator(
        task_id="validate_execution",
        python_callable=validate_etl_execution,
    )

    # Delete cluster
    delete_cluster = DataprocDeleteClusterOperator(
        task_id="delete_cluster",
        project_id=PROJECT_ID,
        cluster_name=CLUSTER_NAME,
        region=REGION,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    # End task
    end = EmptyOperator(task_id="end")

    # Define task dependencies create_cluster >> delete_cluster
    start >> execute_spark_sql >> validate_execution >> delete_cluster >> end
