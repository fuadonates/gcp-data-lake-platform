"""
Salesforce API to BigQuery ETL Pipeline

This DAG extracts data from Salesforce CRM via REST API and loads it into BigQuery
following the Bronze-Silver architecture pattern.

Schedule: Daily at 11:00 AM
Source: Salesforce REST API (SOQL queries)
Destination: BigQuery (bronze → silver layers)
Pattern: Full + Incremental (based on LastModifiedDate)
"""

import logging
from datetime import datetime, timedelta

from airflow import models
from airflow.utils.task_group import TaskGroup
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.google.cloud.operators.dataflow import DataflowStartFlexTemplateOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator

# Configuration (loaded from YAML in production)
PROJECT_ID = "data-platform-prd"
REGION = "us-central1"
GCS_BUCKET = "gs://data-lake-landing"
BRONZE_DATASET = "salesforce_bronze"
SILVER_DATASET = "salesforce_silver"

# Salesforce objects to extract
SALESFORCE_OBJECTS = [
    {
        'name': 'Account',
        'query': 'SELECT Id, Name, Industry, BillingCity, CreatedDate, LastModifiedDate FROM Account',
        'primary_key': 'Id'
    },
    {
        'name': 'Opportunity',
        'query': 'SELECT Id, Name, AccountId, Amount, StageName, CloseDate, LastModifiedDate FROM Opportunity',
        'primary_key': 'Id'
    },
    {
        'name': 'Lead',
        'query': 'SELECT Id, FirstName, LastName, Company, Email, Status, LastModifiedDate FROM Lead',
        'primary_key': 'Id'
    },
    {
        'name': 'Case',
        'query': 'SELECT Id, CaseNumber, Subject, Status, Priority, CreatedDate, LastModifiedDate FROM Case',
        'primary_key': 'Id'
    },
    {
        'name': 'Contact',
        'query': 'SELECT Id, FirstName, LastName, Email, AccountId, LastModifiedDate FROM Contact',
        'primary_key': 'Id'
    }
]

default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'start_date': datetime(2025, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': True,
    'email_on_retry': False,
}


def log_pipeline_start(**context):
    """Log pipeline execution start"""
    logging.info(f"Starting Salesforce extraction pipeline at {datetime.now()}")
    logging.info(f"Extracting {len(SALESFORCE_OBJECTS)} Salesforce objects")


def log_pipeline_end(**context):
    """Log pipeline execution completion"""
    logging.info(f"Salesforce extraction pipeline completed at {datetime.now()}")


with models.DAG(
    dag_id='salesforce_api_to_bigquery',
    description='Extract Salesforce CRM data via API and load to BigQuery',
    schedule_interval='0 11 * * *',  # Daily at 11:00 AM
    catchup=False,
    default_args=default_args,
    tags=['salesforce', 'crm', 'api-integration', 'bronze-silver'],
    max_active_runs=1,
) as dag:

    # Start logging
    start_task = PythonOperator(
        task_id='log_pipeline_start',
        python_callable=log_pipeline_start
    )

    # Process each Salesforce object
    for sf_object in SALESFORCE_OBJECTS:
        object_name = sf_object['name']

        with TaskGroup(group_id=f"{object_name}_pipeline") as object_pipeline:

            # Step 1: Extract from Salesforce API to GCS (JSONL format)
            extract_to_gcs = DataflowStartFlexTemplateOperator(
                task_id=f'extract_{object_name}_api',
                project_id=PROJECT_ID,
                location=REGION,
                body={
                    'launchParameter': {
                        'jobName': f'salesforce-{object_name.lower()}-extraction',
                        'containerSpecGcsPath': f'{GCS_BUCKET}/templates/salesforce-api-connector.json',
                        'environment': {
                            'serviceAccountEmail': f'dataflow-sa@{PROJECT_ID}.iam.gserviceaccount.com',
                            'tempLocation': f'{GCS_BUCKET}/temp/',
                            'stagingLocation': f'{GCS_BUCKET}/staging/',
                        },
                        'parameters': {
                            'project': PROJECT_ID,
                            'secretName': 'salesforce-credentials',
                            'soqlQuery': sf_object['query'],
                            'pageSize': '2000',
                            'outputPath': f'{GCS_BUCKET}/salesforce/{object_name}/{{{{ds}}}}/data.jsonl',
                            'outputFormat': 'JSONL'
                        }
                    }
                }
            )

            # Step 2: Convert JSONL to Parquet for bronze layer
            convert_to_parquet = BashOperator(
                task_id=f'convert_{object_name}_to_parquet',
                bash_command=f'''
                    python /home/airflow/gcs/dags/utils/jsonl_to_parquet.py \
                        --input {GCS_BUCKET}/salesforce/{object_name}/{{{{ds}}}}/data.jsonl \
                        --output {GCS_BUCKET}/salesforce/{object_name}/{{{{ds}}}}/data.parquet
                '''
            )

            # Step 3: Create/Update bronze layer external table
            create_bronze_table = BigQueryInsertJobOperator(
                task_id=f'create_bronze_{object_name}',
                configuration={
                    'query': {
                        'query': f'''
                            CREATE OR REPLACE EXTERNAL TABLE `{PROJECT_ID}.{BRONZE_DATASET}.{object_name}`
                            OPTIONS (
                                format = 'PARQUET',
                                uris = ['{GCS_BUCKET}/salesforce/{object_name}/*/*.parquet']
                            );
                        ''',
                        'useLegacySql': False
                    }
                }
            )

            # Step 4: Merge into silver layer (ACID upsert)
            merge_to_silver = BigQueryInsertJobOperator(
                task_id=f'merge_silver_{object_name}',
                configuration={
                    'query': {
                        'query': f'''
                            MERGE INTO `{PROJECT_ID}.{SILVER_DATASET}.{object_name}` AS target
                            USING `{PROJECT_ID}.{BRONZE_DATASET}.{object_name}` AS source
                            ON target.{sf_object['primary_key']} = source.{sf_object['primary_key']}

                            WHEN MATCHED AND source.LastModifiedDate > target.LastModifiedDate THEN
                                UPDATE SET *

                            WHEN NOT MATCHED THEN
                                INSERT *;
                        ''',
                        'useLegacySql': False
                    }
                }
            )

            # Step 5: Data quality validation
            validate_data = BigQueryInsertJobOperator(
                task_id=f'validate_{object_name}',
                configuration={
                    'query': {
                        'query': f'''
                            -- Data quality checks
                            SELECT
                                '{object_name}' AS table_name,
                                COUNT(*) AS total_records,
                                COUNT(DISTINCT {sf_object['primary_key']}) AS unique_keys,
                                COUNTIF({sf_object['primary_key']} IS NULL) AS null_keys,
                                MIN(LastModifiedDate) AS oldest_record,
                                MAX(LastModifiedDate) AS newest_record,
                                CURRENT_TIMESTAMP() AS validation_timestamp
                            FROM `{PROJECT_ID}.{SILVER_DATASET}.{object_name}`;
                        ''',
                        'useLegacySql': False,
                        'destinationTable': {
                            'projectId': PROJECT_ID,
                            'datasetId': 'metadata',
                            'tableId': 'data_quality_checks'
                        },
                        'writeDisposition': 'WRITE_APPEND'
                    }
                }
            )

            # Define task dependencies within task group
            extract_to_gcs >> convert_to_parquet >> create_bronze_table >> merge_to_silver >> validate_data

        # Connect start task to each object pipeline
        start_task >> object_pipeline

    # End logging
    end_task = PythonOperator(
        task_id='log_pipeline_end',
        python_callable=log_pipeline_end
    )

    # Wait for all object pipelines to complete
    object_pipeline >> end_task
