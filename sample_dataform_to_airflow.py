from __future__ import annotations

import pendulum

from airflow.models.dag import DAG
from airflow.providers.standard.operators.python import PythonOperator

import pandas as pd
import pandas_gbq
from google.cloud import storage, bigquery
from sklearn.cluster import DBSCAN
from datetime import datetime
import numpy as np

# GCP project id
project_id = "binggang-lab"
# GCP dataset id
dataset_id = "customer_ticket"
# GCS bucket name for input and output data
gcs_bucket_name = "bwo-lab"
# path of the input data in Excel
gcs_excel_file_path = "raw_data/raw_data_dataset-tickets-multi-lang3-4k.xlsx"
# landing table name
landing_table = "raw_data_landing"
customer_ticket_view = "customer_ticket_view"
summary_table = "issue_summary"
embedding_table = "issue_embedding"
cluster_table = "issue_clustering"
faq_table = "issue_faq"
final_view = "issue_cluster_wide_view"
knowledge_base_table = "knowledge_base"
batch_id = datetime.now().strftime("%Y%m%d_%H%M%S")


def create_remote_models():
    """Creates remote models in BigQuery for text embedding and generation."""
    sql = f"""
    CREATE OR REPLACE MODEL
      `{project_id}.{dataset_id}.text_embedding_model` REMOTE
    WITH CONNECTION `us.bq_llm_multi_con` OPTIONS(ENDPOINT = 'text-embedding-005');
    CREATE OR REPLACE MODEL
      `{project_id}.{dataset_id}.text_multilingual_embedding_model` REMOTE
    WITH CONNECTION `us.bq_llm_multi_con` OPTIONS(ENDPOINT = 'text-multilingual-embedding-002');
    CREATE OR REPLACE MODEL
      `{project_id}.{dataset_id}.gemini_gemini_20_model` REMOTE
    WITH CONNECTION `us.bq_llm_multi_con` OPTIONS(ENDPOINT = 'gemini-2.0-flash');
    """
    try:
        pandas_gbq.read_gbq(sql, project_id=project_id)
        print("Successfully created remote models.")
    except Exception as e:
        print(f"An error occurred: {e}")


def load_data_from_gcs_to_bq():
    """Reads an Excel file from GCS and appends it to a BigQuery table."""
    excel_sheet_name = 0
    try:
        gcs_uri = f"gs://{gcs_bucket_name}/{gcs_excel_file_path}"
        print(f"Reading Excel file from: {gcs_uri}")

        df = pd.read_excel(gcs_uri, sheet_name=excel_sheet_name, engine='openpyxl')
        df["batch_id"] = batch_id

        if df.empty:
            print("The Excel file is empty or the specified sheet has no data. Nothing to append.")
            return

        df = df.drop(columns=["tag_8"])

        print(f"Successfully read {len(df)} rows from the Excel file.")

        full_bq_table_id = f"{project_id}.{dataset_id}.{landing_table}"
        print(f"Appending data to BigQuery table: {full_bq_table_id}")

        pandas_gbq.to_gbq(
            dataframe=df,
            destination_table=f"{dataset_id}.{landing_table}",
            project_id=project_id,
            if_exists="append",
        )
        print(f"Successfully appended {len(df)} rows to BigQuery table: {full_bq_table_id}")
    except FileNotFoundError:
        print(f"Error: The file was not found at GCS path: gs://{gcs_bucket_name}/{gcs_excel_file_path}")
    except Exception as e:
        print(f"An error occurred: {e}")


def create_customer_ticket_view():
    """Creates a view from the raw data landing table."""
    sql = f"""
    SELECT
      cast(id as string) as id,
      CONCAT(subject, '\\n', body) AS customer_issue,
      answer AS answer,
      language AS ticket_language,
      batch_id
    FROM
      `{project_id}.{dataset_id}.{landing_table}`
    """
    try:
        bqclient = bigquery.Client(project=project_id)
        view_id = f"{project_id}.{dataset_id}.{customer_ticket_view}"
        view = bigquery.Table(view_id)
        view.view_query = sql
        view = bqclient.create_table(view, exists_ok=True)
        print(f"Successfully created view {view_id}")
    except Exception as e:
        print(f"An error occurred: {e}")


def summarize_tickets():
    """Summarizes customer tickets using a Gemini model."""
    sql = f"""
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
                '##5. Analyze the reply_content and check if customer servie just ask more details from users without giving any solution'
                '##6. Your user issue summary and answer output should be in the same language(', ticket_language ,') as the following <customer_question>',
                '</instruction>',
                '<output_format>',
                '{{\\"user_issue\\": \\"the user issue, without any double quota(\\") sign in the text\\", \\"unspecified_issue\\": \\"should return true if customer is asking for help with an unspecified issue, otherwise return false\\", \\"answer\\": \\"detailed solution provided by human agent, without any double quota(\\") sign in the text\\",\\"need_user_input\\":\\"true|false\\",\\"user_sentiment\\":\\"positive|negative|neutral\\"}}'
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
    """
    try:
        df = pandas_gbq.read_gbq(sql, project_id=project_id, dialect="standard")
        if not df.empty:
            pandas_gbq.to_gbq(
                dataframe=df,
                destination_table=f"{dataset_id}.{summary_table}",
                project_id=project_id,
                if_exists="append",
            )
            print(f"Successfully write {len(df)} rows to table {project_id}.{dataset_id}.{summary_table}.")
        else:
            print(f"Query returned no data. Empty table {project_id}.{dataset_id}.{summary_table} created.")
    except Exception as e:
        print(f"An error occurred: {e}")


def create_embeddings():
    """Creates embeddings for the summarized tickets."""
    sql = f"""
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
    """
    try:
        df = pandas_gbq.read_gbq(sql, project_id=project_id, dialect="standard")
        if not df.empty:
            pandas_gbq.to_gbq(
                dataframe=df,
                destination_table=f"{dataset_id}.{embedding_table}",
                project_id=project_id,
                if_exists="append",
            )
            print(f"Successfully write {len(df)} rows to table {project_id}.{dataset_id}.{embedding_table}.")
    except Exception as e:
        print(f"An error occurred: {e}")


def cluster_embeddings():
    """Clusters the embeddings using DBSCAN."""
    min_tickets_in_cluster = 5
    eps = 0.2

    sql = f"""
    SELECT ticket_language, count(*) AS ticket_cnt FROM
    `{project_id}.{dataset_id}.{summary_table}`
    WHERE batch_id = '{batch_id}'
    GROUP BY ticket_language
    """
    df_summary = pandas_gbq.read_gbq(sql, project_id=project_id, dialect='standard')

    sql = f"""
    DELETE FROM `{project_id}.{dataset_id}.{cluster_table}` WHERE batch_id = '{batch_id}'
    """
    try:
        pandas_gbq.read_gbq(sql, project_id=project_id, dialect="standard")
        print(f"Successfully deleted rows from {project_id}.{dataset_id}.{cluster_table} with batch_id = '{batch_id}'")
    except Exception as e:
        print(f"An error occurred: {e}")

    for index, row in df_summary.iterrows():
        print(f"Processing #{index}: {row.to_dict()}")
        ticket_cnt = row.to_dict()['ticket_cnt']
        ticket_language = row.to_dict()['ticket_language']

        query = f"""
        SELECT * FROM `{project_id}.{dataset_id}.{embedding_table}`
        where ticket_language = '{ticket_language}' AND batch_id = '{batch_id}'
        """
        df = pandas_gbq.read_gbq(query, project_id=project_id, dialect='standard')

        df['ml_generate_embedding_result'].apply(lambda x: x.tolist())
        df = df[df['ml_generate_embedding_result'].apply(len) > 0]

        embeddings = np.stack(df['ml_generate_embedding_result'].apply(lambda x: np.array(x)).to_numpy())

        dbscan = DBSCAN(eps=eps, min_samples=min_tickets_in_cluster, metric='cosine')
        clusters = dbscan.fit_predict(embeddings)

        df.loc[df.index[:len(clusters)], 'cluster_id'] = pd.Series(clusters, index=df.index[:len(clusters)])
        df['cluster_id'] = df['cluster_id'].astype(int).astype(str) + "|" + str(index)
        pandas_gbq.to_gbq(df[['batch_id', 'id', 'ticket_language', 'cluster_id']], f'{project_id}.{dataset_id}.{cluster_table}', project_id=project_id, if_exists='append')


def generate_faqs():
    """Generates FAQs from the clustered data."""
    sql = f"""
      WITH summary AS (
        SELECT
          batch_id, cluster_id, ticket_language,
          num_tickets,
          REGEXP_REPLACE(REGEXP_REPLACE(TRIM(REGEXP_REPLACE(ml_generate_text_llm_result, r'^```json|```$', '')), '\\n', '\\\\n'),'(\\n)+}}$','}}') as generated_text,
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
                'please analyze the following group of issues and coresponding answers, and then summarize them: \\n\\n',
                '<instructions>',
                '## 1. Analyze all the issues and summarize them into a single line title and a suggested answer in ', t1.ticket_language ,' language \\n\\n',
                '## 2. The title should briefly reflect users\\\\' issues in one short sentence\\n\\n',
                '## 3. The answer should be as detail as possible\\n\\n',
                '### 3.1 but do not just merge answers, and do not contains duplicate sentences\\n\\n',
                '### 3.2 should be in a tone of customer service so that it can be directly used to anwer other users who have the same question\\n\\n',
                '### 3.3 Do not output multi line answers, use \\n to separate paragraphs instead of using <U+000A> and output them in single line.\\n\\n',
                '## 4. Do not add any extra comments and explainations \\n\\n',
                '## 5. Generate a single title and answer for all the issues, don not geneate each issue a title \\n\\n',
                '## 6. REVIEW your generated title and answer again and DO NOT include any double quota(\\") and make sure you generated a valid json without any <U+000A>\\n\\n',
                '</instructions>\\n\\n',
                '<output_format>\\n\\n',
                'You should output a single line json, do not put title and answer in different lines, correct example:\\n\\n',
                '{{\\"title\\": \\"a single line title, without any double quota(\\") sign in the text\\", \\"answer\\": \\"paragraph1\\n paragraph2\\n paragraph3\\n ..., without any double quota(\\") sign and <U+000A> in the text\\"}}'
                '</output_format>\\n\\n',
                'Here are the issues you are going to analyze:\\n\\n',
                STRING_AGG(CONCAT('<issues><issue>', customer_issue, '</issue><answer>', answer,'</answer></issues>'), "\\n\\n")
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
    """
    try:
        df = pandas_gbq.read_gbq(sql, project_id=project_id, dialect="standard")
        if not df.empty:
            pandas_gbq.to_gbq(
                dataframe=df,
                destination_table=f"{dataset_id}.{faq_table}",
                project_id=project_id,
                if_exists="append",
            )
            print(f"Successfully write {len(df)} rows to table {project_id}.{dataset_id}.{faq_table}.")
    except Exception as e:
        print(f"An error occurred: {e}")


def deduplicate_faqs():
    """Removes duplicate FAQs and generates a knowledge base."""
    sql = f"""
    WITH search_result AS (
        SELECT *
        FROM
          VECTOR_SEARCH(
            TABLE `{project_id}.{dataset_id}.{faq_table}`,
            'title_embedding',
            TABLE `{project_id}.{dataset_id}.{faq_table}`,
            'title_embedding',
            top_k => 2,
            options => '{{"use_brute_force":true}}'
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
    """
    try:
        df = pandas_gbq.read_gbq(sql, project_id=project_id, dialect="standard")
        if not df.empty:
            pandas_gbq.to_gbq(
                dataframe=df,
                destination_table=f"{dataset_id}.{knowledge_base_table}",
                project_id=project_id,
                if_exists="append",
            )
            print(f"Successfully write {len(df)} rows to table {project_id}.{dataset_id}.{knowledge_base_table}.")
    except Exception as e:
        print(f"An error occurred: {e}")


with DAG(
    dag_id="airflow_rag_workflow",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    schedule=None,
    tags=["rag", "bigquery", "gemini"],
) as dag:
    create_remote_models_task = PythonOperator(
        task_id="create_remote_models",
        python_callable=create_remote_models,
    )

    load_data_task = PythonOperator(
        task_id="load_data_from_gcs_to_bq",
        python_callable=load_data_from_gcs_to_bq,
    )

    create_view_task = PythonOperator(
        task_id="create_customer_ticket_view",
        python_callable=create_customer_ticket_view,
    )

    summarize_tickets_task = PythonOperator(
        task_id="summarize_tickets",
        python_callable=summarize_tickets,
    )

    create_embeddings_task = PythonOperator(
        task_id="create_embeddings",
        python_callable=create_embeddings,
    )

    cluster_embeddings_task = PythonOperator(
        task_id="cluster_embeddings",
        python_callable=cluster_embeddings,
    )

    generate_faqs_task = PythonOperator(
        task_id="generate_faqs",
        python_callable=generate_faqs,
    )

    deduplicate_faqs_task = PythonOperator(
        task_id="deduplicate_faqs",
        python_callable=deduplicate_faqs,
    )

    create_remote_models_task >> load_data_task >> create_view_task >> summarize_tickets_task >> create_embeddings_task >> cluster_embeddings_task >> generate_faqs_task >> deduplicate_faqs_task