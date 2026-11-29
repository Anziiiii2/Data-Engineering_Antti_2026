#from airflow.models import Variable
from airflow import DAG
from airflow.decorators import task
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.hooks.base import BaseHook
from google.cloud import bigquery
from google.cloud import bigquery
from google.oauth2 import service_account
import json
import pandas as pd
from datetime import datetime

#Source data loacation in BQ
SOURCE_PROJECT_ID = "bigquery-public-data"
SOURCE_DATASET_ID = "world_bank_global_population"
SOURCE_TABLE = "population_by_country"

#Target data location in BQ
TARGET_PROJECT_ID = "automated-shape-317108"
TARGET_DATASET_ID = "test_data" #Create this if not exist
TARGET_TABLE = "airflow_pop_test_2025"


with DAG(
    dag_id="bq_python_etl",
    start_date=datetime(2024, 1, 1),
    schedule=None,        # Airflow ≥ 2.7 uses `schedule` instead of schedule_interval
    catchup=False,
    tags=["bigquery"],
):

    # -----------------------------
    # 1. READ FROM BIGQUERY
    # -----------------------------
    read_query = f"""
        SELECT *
        FROM `{SOURCE_PROJECT_ID}.{SOURCE_DATASET_ID}.{SOURCE_TABLE}`
    """

    extract_task = BigQueryInsertJobOperator(
        task_id="extract_task",
        gcp_conn_id="gcp_bq_con",
        configuration={
            "query": {
                "query": read_query,
                "useLegacySql": False,
                "destinationTable": {
                    "projectId": TARGET_PROJECT_ID,
                    "datasetId": TARGET_DATASET_ID,
                    "tableId": "temp_extract_table",
                },
                "writeDisposition": "WRITE_TRUNCATE",
            }
        },
    )

    # -----------------------------
    # 2. TRANSFORM IN PYTHON
    # -----------------------------

    @task
    def transform_data():
        # Get Airflow connection
        conn = BaseHook.get_connection("gcp_bq_con")

        # Parse credentials (assuming JSON key is stored in 'extra' field)
        keyfile_dict = json.loads(conn.extra_dejson.get("keyfile_dict"))
        credentials = service_account.Credentials.from_service_account_info(keyfile_dict)

        # Initialize BigQuery client
        client = bigquery.Client(
            project=conn.extra_dejson.get(TARGET_PROJECT_ID),
            credentials=credentials
        )

        # Load the temporary extract table into a pandas DataFrame
        temp_table = f"{TARGET_PROJECT_ID}.{TARGET_DATASET_ID}.temp_extract_table"
        df = client.query(f"SELECT * FROM `{temp_table}`").to_dataframe()

        # ---- YOUR TRANSFORM LOGIC ----
        df_tr = df.T  # Transpose
        # 1 Column headers are not ok
        df_tr.columns = df_tr.iloc[0]  # Rename column headers
        # 2 Useless rows, (1,2)
        df_tr = df_tr.drop(df_tr.index[[0, 1]])
        # 3 Time inofrmation not in a good format.
        df_tr.reset_index(inplace=True)
        df_tr.columns.name = None
        df_tr = df_tr.rename(columns={'index': 'year'})
        df_tr['year'] = pd.to_numeric(df_tr['year'].str[5:9])
        df_tr.drop(df_tr.tail(1).index, inplace=True)

        df_tr = df_tr[['year', 'Finland', 'Sweden','Norway', 'Denmark', 'Iceland']]
        df_tr = df_tr.astype(int)
        # Save transformed data locally
        out_path = "/tmp/transformed.csv"
        df.to_csv(out_path, index=False)

        return out_path  # Returned value passed to next task

    transformed_file = transform_data()

    # -----------------------------
    # 3. LOAD BACK INTO BIGQUERY
    # -----------------------------
    @task
    def load_to_bigquery(csv_path):
        # Get Airflow connection
        conn = BaseHook.get_connection("gcp_bq_con")

        # Parse credentials (assuming JSON key is stored in 'extra' field)
        keyfile_dict = json.loads(conn.extra_dejson.get("keyfile_dict"))
        credentials = service_account.Credentials.from_service_account_info(keyfile_dict)

        # Initialize BigQuery client
        client = bigquery.Client(
            project=conn.extra_dejson.get(TARGET_PROJECT_ID),
            credentials=credentials
        )

        job = client.load_table_from_file(
            open(csv_path, "rb"),
            f"{TARGET_PROJECT_ID}.{TARGET_DATASET_ID}.{TARGET_TABLE}",
            job_config=bigquery.LoadJobConfig(
                source_format=bigquery.SourceFormat.CSV,
                autodetect=True,
                write_disposition="WRITE_TRUNCATE"
            ),
        )

        job.result()  # Wait for the load job to finish
        return "loaded"

    load_task = load_to_bigquery(transformed_file)

    extract_task >> transformed_file >> load_task
