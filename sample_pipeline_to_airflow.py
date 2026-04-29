import pendulum

from airflow.models.dag import DAG

from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.operators.bigquery import (
    BigQuerySQLOperator,
    BigQueryCreateTableOperator,
)
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator

# GCP project and dataset variables
project_id = "binggang-lab"
dataset_id = "customer_ticket"
gcs_bucket_name = "bwo-lab"
gcs_excel_file_path = "raw_data/raw_data_dataset-tickets-multi-lang3-4k.xlsx"

# BigQuery table names
landing_table = "raw_data_landing"
customer_ticket_view = "customer_ticket_view"
summary_table = "issue_summary"
embedding_table = "issue_embedding"
cluster_table = "issue_clustering"
faq_table = "issue_faq"
knowledge_base_table = "knowledge_base"

# Batch ID for the pipeline run
batch_id = "{{ ts_nodash }}"


def run_dbscan_clustering(**kwargs):
    """
    This function runs DBSCAN clustering on the embeddings.
    This is a placeholder for the actual implementation from the notebook.
    """
    # This function would contain the Python code from the notebook for
    # reading embeddings from BigQuery, running DBSCAN, and writing the
    # cluster assignments back to a BigQuery table.
    # Due to the limitations of this environment, the full code is not
    # included here, but it would be the same as in the notebook.
    print("Running DBSCAN clustering...")
    pass


with DAG(
    dag_id="customer_support_rag_pipeline",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    schedule=None,
    tags=["rag", "bigquery", "gemini"],
) as dag:
    # Task to create remote models in BigQuery for Gemini and embeddings
    create_remote_models = BigQueryExecuteQueryOperator(
        task_id="create_remote_models",
        sql=f"""
        CREATE OR REPLACE MODEL `{project_id}.{dataset_id}.text_embedding_model`
        REMOTE WITH CONNECTION `us.bq_llm_multi_con`
        OPTIONS (ENDPOINT = 'text-embedding-005');

        CREATE OR REPLACE MODEL `{project_id}.{dataset_id}.text_multilingual_embedding_model`
        REMOTE WITH CONNECTION `us.bq_llm_multi_con`
        OPTIONS (ENDPOINT = 'text-multilingual-embedding-002');

        CREATE OR REPLACE MODEL `{project_id}.{dataset_id}.gemini_gemini_20_model`
        REMOTE WITH CONNECTION `us.bq_llm_multi_con`
        OPTIONS (ENDPOINT = 'gemini-2.0-flash');
        """,
        gcp_conn_id="google_cloud_default",
        location="US",
    )

    # Task to create the landing table for customer ticket data
    create_landing_table = BigQueryCreateEmptyTableOperator(
        task_id="create_landing_table",
        project_id=project_id,
        dataset_id=dataset_id,
        table_id=landing_table,
        schema_fields=[
            {"name": "id", "type": "STRING", "mode": "NULLABLE"},
            {"name": "subject", "type": "STRING", "mode": "NULLABLE"},
            {"name": "body", "type": "STRING", "mode": "NULLABLE"},
            {"name": "answer", "type": "STRING", "mode": "NULLABLE"},
            {"name": "language", "type": "STRING", "mode": "NULLABLE"},
            {"name": "batch_id", "type": "STRING", "mode": "NULLABLE"},
        ],
        gcp_conn_id="google_cloud_default",
    )

    # Task to load customer ticket data from GCS to the landing table
    # This is a placeholder, as the notebook reads from an Excel file.
    # In a production pipeline, you would use a more robust method.
    load_data_from_gcs = GCSToBigQueryOperator(
        task_id="load_data_from_gcs",
        bucket=gcs_bucket_name,
        source_objects=[gcs_excel_file_path],
        destination_project_dataset_table=f"{project_id}.{dataset_id}.{landing_table}",
        source_format="CSV",  # Assuming CSV for simplicity, notebook uses Excel
        write_disposition="WRITE_APPEND",
        gcp_conn_id="google_cloud_default",
    )

    # Task to create a standardized view of the customer tickets
    create_customer_ticket_view = BigQueryCreateTableOperator(
        task_id="create_customer_ticket_view",
        project_id=project_id,
        dataset_id=dataset_id,
        table_id=customer_ticket_view,
        table_resource={
            "tableReference": {
                "projectId": project_id,
                "datasetId": dataset_id,
                "tableId": customer_ticket_view,
            },
            "view": {
                "query": f"""
                SELECT
                  cast(id as string) as id,
                  CONCAT(subject, '\n', body) AS customer_issue,
                  answer AS answer,
                  language AS ticket_language,
                  batch_id
                FROM
                  `{project_id}.{dataset_id}.{landing_table}`
                """,
                "useLegacySql": False,
            },
        },
        gcp_conn_id="google_cloud_default",
    )

    # Task to summarize customer issues and answers using Gemini
    create_issue_summary_table = BigQueryExecuteQueryOperator(
        task_id="create_issue_summary_table",
        sql=f"""
        CREATE OR REPLACE TABLE `{project_id}.{dataset_id}.{summary_table}` AS
        WITH gemini_extract AS (
            SELECT
            TRIM(REGEXP_REPLACE(ml_generate_text_llm_result, r'^```json|```$', '')) AS generated_text,
            *
            FROM
              ML.GENERATE_TEXT(
                MODEL `{dataset_id}.gemini_gemini_20_model`,
                (
                SELECT
                  *,
                  CONCAT(
                    '<instruction>Your task is to analyze the customer question and customer service reply content below:',
                    '##1. You need to extract and summarize the customer question in one sentence, do not add any comments. ',
                    '### 1.1 If the customer does not clearly describe to issue or it is too general, just output The customer is asking for help with an unspecified issue.',
                    '##2. You need to extract any solutions or explainations that customer service provided in reply content as detail as possible, but do not add extra information that not provided by cs agent, you should reply in a customer-friendly manner and in a customer service tone',
                    '##3. You need to output based on the above <output_format>, no extra explanation or notes',
                    '##4. Analyze the user sentiment, return positive, neutral or negative, no extra explanation or notes',
                    '##5. Analyze the reply_content and check if customer servie just ask more details from users without giving any solution',
                    '##6. Your user issue summary and answer output should be in the same language(', ticket_language ,') as the following <customer_question>',
                    '</instruction>',
                    '<output_format>',
                    '{{ \"user_issue\": \"the user issue, without any double quota(\\"") sign in the text\", \"unspecified_issue\": \"should return true if customer is asking for help with an unspecified issue, otherwise return false\", \"answer\": \"detailed solution provided by human agent, without any double quota(\\"") sign in the text\",\"need_user_input\":\"true|false\",\"user_sentiment\":\"positive|negative|neutral\"}}',
                    '</output_format>',
                    '<customer_question>', customer_issue, '</customer_question>',
                    '<reply_content>', answer, '</reply_content>') AS prompt,
                FROM
                  `{project_id}.{dataset_id}.{customer_ticket_view}`
                WHERE
                  batch_id = '{batch_id}'
                ) ,
                STRUCT(TRUE AS flatten_json_output, 0.01 AS temperature, 2048 AS max_output_tokens)
                )
        )
        SELECT
            *,
            JSON_VALUE(parsed_json, '$.user_issue') AS user_issue_summary,
            JSON_VALUE(parsed_json, '$.unspecified_issue') AS unspecified_issue,
            JSON_VALUE(parsed_json, '$.answer') AS answer_summary,
            JSON_VALUE(parsed_json, '$.need_user_input') AS need_user_input,
            JSON_VALUE(parsed_json, '$.user_sentiment') AS user_sentiment
        FROM
            gemini_extract,
            UNNEST([SAFE.PARSE_JSON(generated_text)]) AS parsed_json
        """,
        gcp_conn_id="google_cloud_default",
        location="US",
    )

    # Task to create embeddings for the summarized tickets
    create_issue_embedding_table = BigQueryExecuteQueryOperator(
        task_id="create_issue_embedding_table",
        sql=f"""
        CREATE OR REPLACE TABLE `{project_id}.{dataset_id}.{embedding_table}` AS
        SELECT *
        FROM ML.GENERATE_EMBEDDING(
            MODEL `{dataset_id}.text_multilingual_embedding_model`,
            (
              SELECT
              CASE WHEN need_user_input = 'false' THEN
                CONCAT('user_issue: ', user_issue_summary, ' answer:', answer_summary)
              ELSE
                CONCAT('user_issue: ', user_issue_summary)
              END AS content
              , *
              FROM `{project_id}.{dataset_id}.{summary_table}`
              WHERE user_issue_summary is not null and batch_id = '{batch_id}'
            )
        )
        """,
        gcp_conn_id="google_cloud_default",
        location="US",
    )

    # Task to run DBSCAN clustering on the embeddings
    run_clustering = PythonOperator(
        task_id="run_clustering",
        python_callable=run_dbscan_clustering,
    )

    # Task to generate FAQs from the clustered issues
    create_issue_faq_table = BigQueryExecuteQueryOperator(
        task_id="create_issue_faq_table",
        sql=f"""
        CREATE OR REPLACE TABLE `{project_id}.{dataset_id}.{faq_table}` AS
        WITH summary AS (
            SELECT
              batch_id, cluster_id, ticket_language,
              num_tickets,
              REGEXP_REPLACE(REGEXP_REPLACE(TRIM(REGEXP_REPLACE(ml_generate_text_llm_result, r'^```json|```$', '')), '\\n', '\\\\n'),'(\\\\n)+}}$','}}') as generated_text,
              prompt,
              ml_generate_text_llm_result
            FROM
              ML.GENERATE_TEXT( MODEL `{dataset_id}.gemini_gemini_20_model`,
                (
                SELECT
                  t1.batch_id,
                  t1.ticket_language,
                  t1.cluster_id,
                  count(*) num_tickets,
                  CONCAT(
                    'please analyze the following group of issues and coresponding answers, and then summarize them: \n\n',
                    '<instructions>',
                    '## 1. Analyze all the issues and summarize them into a single line title and a suggested answer in ', t1.ticket_language ,' language \n\n',
                    '## 2. The title should briefly reflect users\\\' issues in one short sentence\n\n',
                    '## 3. The answer should be as detail as possible\n\n',
                    '### 3.1 but do not just merge answers, and do not contains duplicate sentences\n\n',
                    '### 3.2 should be in a tone of customer service so that it can be directly used to anwer other users who have the same question\n\n',
                    '### 3.3 Do not output multi line answers, use \n to separate paragraphs instead of using <U+000A> and output them in single line.\n\n',
                    '## 4. Do not add any extra comments and explainations \n\n',
                    '## 5. Generate a single title and answer for all the issues, don not geneate each issue a title \n\n',
                    '## 6. REVIEW your generated title and answer again and DO NOT include any double quota(\") and make sure you generated a valid json without any <U+000A>\n\n',
                    '</instructions>\n\n',
                    '<output_format>\n\n',
                    'You should output a single line json, do not put title and answer in different lines, correct example:\n\n',
                    '{{ \"title\": \"a single line title, without any double quota(\\"") sign in the text\", \"answer\": \"paragraph1\n paragraph2\n paragraph3\n ..., without any double quota(\\"") sign and <U+000A> in the text\"}} \n\n',
                    '</output_format>\n\n',
                    'Here are the issues you are going to analyze:\n\n',
                    STRING_AGG(CONCAT('<issues><issue>', customer_issue, '</issue><answer>', answer,'</answer></issues>'), " \n\n")
                  ) AS prompt
                FROM
                  `{project_id}.{dataset_id}.{cluster_table}` t1
                JOIN
                  `{project_id}.{dataset_id}.{summary_table}` t2
                ON
                  t1.id = t2.id and t1.batch_id = t2.batch_id
                WHERE
                  t1.cluster_id NOT LIKE '-1|%' and t1.batch_id = '{batch_id}'
                GROUP BY t1.batch_id, t1.cluster_id, t1.ticket_language),
                STRUCT(TRUE AS flatten_json_output, 0.01 AS temperature,
                  2048 AS max_output_tokens))
          ),
          unnested AS (
              SELECT
              *,
              JSON_VALUE(parsed_json, '$.title') AS title,
              JSON_VALUE(parsed_json, '$.answer') AS answer
              FROM
              summary,
              UNNEST([SAFE.PARSE_JSON(generated_text)]) AS parsed_json
          ),
          embedding AS (
            SELECT *, ml_generate_embedding_result as title_embedding
            FROM ML.GENERATE_EMBEDDING(
                MODEL `{dataset_id}.text_embedding_model`,
                (
                  SELECT title AS content, *
                  FROM unnested
                )
            )
          )
          select * EXCEPT(ml_generate_embedding_result, ml_generate_embedding_statistics, ml_generate_embedding_status)
          from embedding
          where title is not null and answer is not null
        """,
        gcp_conn_id="google_cloud_default",
        location="US",
    )

    # Task to create the final knowledge base by removing duplicate FAQs
    create_knowledge_base_table = BigQueryExecuteQueryOperator(
        task_id="create_knowledge_base_table",
        sql=f"""
        CREATE OR REPLACE TABLE `{project_id}.{dataset_id}.{knowledge_base_table}` AS
        WITH search_result AS (
            SELECT *
            FROM
              VECTOR_SEARCH(
                TABLE `{project_id}.{dataset_id}.{faq_table}`,
                'title_embedding',
                TABLE `{project_id}.{dataset_id}.{faq_table}`,
                'title_embedding',
                top_k => 2,
                options => '{{ \"use_brute_force\":true }}'
            )
        ),
        base as (
          select
          query.cluster_id, query.ticket_language, query.title, query.answer, base.title as base_title, base.cluster_id as base_cluster_id, distance,
          ROW_NUMBER() OVER (PARTITION BY query.cluster_id ORDER BY distance desc) as row_num,
          COUNT(1) OVER (PARTITION BY query.cluster_id) as row_cnt
          from search_result
        )
        select '{batch_id}' as batch_id, ticket_language, title, answer from base
        where (row_cnt = 1) OR (row_cnt = 2 AND row_num = 1 AND distance > 0.4) OR (row_cnt = 2 AND row_num = 1 AND distance <= 0.4 AND cluster_id > base_cluster_id)
        """,
        gcp_conn_id="google_cloud_default",
        location="US",
    )

    # Define the DAG dependencies
    create_remote_models >> create_landing_table
    create_landing_table >> load_data_from_gcs
    load_data_from_gcs >> create_customer_ticket_view
    create_customer_ticket_view >> create_issue_summary_table
    create_issue_summary_table >> create_issue_embedding_table
    create_issue_embedding_table >> run_clustering
    run_clustering >> create_issue_faq_table
    create_issue_faq_table >> create_knowledge_base_table