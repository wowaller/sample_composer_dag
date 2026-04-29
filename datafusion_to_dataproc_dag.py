import datetime
from airflow import models
from airflow.providers.google.cloud.operators.datafusion import CloudDataFusionStartPipelineOperator
from airflow.providers.google.cloud.operators.dataproc import DataprocSubmitJobOperator
from httplib2.auth import params

class TemplatedCloudDataFusionStartPipelineOperator(CloudDataFusionStartPipelineOperator):
    template_fields = CloudDataFusionStartPipelineOperator.template_fields + ('project_id', 'location')

# Default arguments for the DAG
default_args = {
    # 'start_date': datetime.datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': datetime.timedelta(minutes=5),
}

with models.DAG(
    'datafusion_to_dataproc_sync',
    default_args=default_args,
    schedule_interval=None,  # Trigger manually
    catchup=False,
    tags=['datafusion', 'dataproc', 'spark_sql'],
    params={
        "gcp_project_id": "binggang-lab",
        "datafusion_location": "us-east4",
        "datafusion_instance_name": "test-east4",
        "datafusion_pipeline_id": "mysql_to_BQ_detail",
        "dataproc_cluster_name": "cluster-9055",
        "dataproc_location": "us-central1",
        "gcs_output_location": "gs://bwo-lab/temp/test2/",
        "source_table_name": "default.test1",
        "target_table_name": "default.test2",
        "partition_col": "create_date",
        # "filter_val": '{{ ds }}',
    }
) as dag:
    # project_id =
    # location =

    # 1. Run Data Fusion Pipeline
    start_pipeline = TemplatedCloudDataFusionStartPipelineOperator(
        task_id="start_datafusion_pipeline",
        location="{{ params.datafusion_location }}",
        pipeline_name="{{ params.datafusion_pipeline_id }}",
        instance_name="{{ params.datafusion_instance_name }}",
        project_id="{{ params.gcp_project_id }}",
        # Wait for the pipeline to complete before moving to the next task
        success_states=['COMPLETED'],
    )

    # start_pipeline = CloudDataFusionStartPipelineOperator(
    #     task_id="start_datafusion_pipeline",
    #     location="us-east4",
    #     pipeline_name="mysql_to_BQ_detail",
    #     instance_name="test-east4",
    #     project_id="binggang-lab",
    #     # Wait for the pipeline to complete before moving to the next task
    #     success_states=['COMPLETED'],
    # )

    # start_pipeline = CloudDataFusionStartPipelineOperator(
    #     location=LOCATION,
    #     pipeline_name=PIPELINE_NAME,
    #     instance_name=INSTANCE_NAME,
    #     pipeline_timeout=1000,
    #     task_id="start_pipeline",
    # )

    # 2. Dataproc Spark SQL - Create/Repair External Table
    # We assume the Data Fusion pipeline outputs Parquet or similar to the GCS location.
    # This query creates an external table pointing to that location and repairs partitions.
    repair_table_query = """
        SET spark.sql.sources.partitionOverwriteMode = dynamic;
        
        MSCK REPAIR TABLE {{ params.source_table_name }};
        
        CREATE TABLE IF NOT EXISTS {{ params.target_table_name }}
        LIKE {{ params.source_table_name }}
        LOCATION '{{ params.gcs_output_location }}';
        
        INSERT INTO {{ params.target_table_name }} PARTITION ({{ params.partition_col }})
        SELECT * FROM {{ params.source_table_name }}
        WHERE {{ params.partition_col }} = '{{ ds }}';
    """

    repair_table_job = {
        "reference": {"project_id": "{{ params.gcp_project_id }}"},
        "placement": {"cluster_name": "{{ params.dataproc_cluster_name }}"},
        "spark_sql_job": {
            "query_list": {"queries": [repair_table_query]},
        },
    }

    repair_table_task = DataprocSubmitJobOperator(
        task_id="repair_data_table",
        project_id="{{ params.gcp_project_id }}",
        region="{{ params.dataproc_location }}",
        job=repair_table_job,
    )

    # 3. Dataproc Spark SQL - Copy Table
    # Create target table with same schema and insert data.
    # copy_table_query = """
    #
    # """
    #
    # copy_table_job = {
    #     "reference": {"project_id": "{{ params.gcp_project }}"},
    #     "placement": {"cluster_name": "{{ params.dataproc_cluster_name }}"},
    #     "spark_sql_job": {
    #         "query_list": {"queries": [copy_table_query]},
    #     },
    # }
    #
    # copy_table_task = DataprocSubmitJobOperator(
    #     task_id="copy_data_table",
    #     project_id="{{ params.gcp_project }}",
    #     region="{{ params.gcp_location }}",
    #     job=copy_table_job,
    # )

    # Define Dependencies
    start_pipeline >> repair_table_task # >> copy_table_task
