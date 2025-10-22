"""
SQL Server Change Tracking to BigQuery - Near Real-Time Pipeline

This DAG implements near real-time data synchronization from SQL Server to BigQuery
using SQL Server Change Tracking feature for incremental updates.

Schedule: Every 30 minutes
Source: SQL Server (Change Tracking enabled)
Destination: BigQuery (bronze → silver layers)
Pattern: Incremental CDC (Change Data Capture)
"""

from datetime import datetime, timedelta
from airflow import models
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.operators.dataflow import DataflowStartFlexTemplateOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator

# Configuration
PROJECT_ID = "data-platform-prd"
REGION = "us-central1"
GCS_BUCKET = "gs://data-lake-landing"
BRONZE_DATASET = "sqlserver_bronze"
SILVER_DATASET = "sqlserver_silver"

# Tables with Change Tracking enabled
CHANGE_TRACKED_TABLES = [
    'Carriers',
    'Shipments',
    'TrackingEvents',
    'DeliveryStatus',
    'CarrierPerformance'
]

default_args = {
    'owner': 'data-engineering',
    'depends_on_past': True,  # Important for CDC
    'start_date': datetime(2025, 1, 1),
    'retries': 3,
    'retry_delay': timedelta(minutes=2),
    'email_on_failure': True,
}


def get_last_sync_version(**context):
    """
    Retrieve last synchronized change tracking version from BigQuery metadata table.
    This ensures we only fetch changes since last run.
    """
    from google.cloud import bigquery

    client = bigquery.Client(project=PROJECT_ID)
    query = f'''
        SELECT MAX(sync_version) AS last_version
        FROM `{PROJECT_ID}.metadata.change_tracking_watermark`
        WHERE source_system = 'sqlserver'
    '''
    result = client.query(query).result()
    last_version = list(result)[0].last_version or 0

    # Store in XCom for downstream tasks
    context['task_instance'].xcom_push(key='last_sync_version', value=last_version)
    return last_version


def update_sync_version(**context):
    """Update watermark table with latest sync version"""
    from google.cloud import bigquery

    client = bigquery.Client(project=PROJECT_ID)
    current_version = context['task_instance'].xcom_pull(key='current_sync_version')

    query = f'''
        INSERT INTO `{PROJECT_ID}.metadata.change_tracking_watermark`
        (source_system, sync_version, sync_timestamp)
        VALUES ('sqlserver', {current_version}, CURRENT_TIMESTAMP())
    '''
    client.query(query).result()


with models.DAG(
    dag_id='sql_server_change_tracking_realtime',
    description='Near real-time SQL Server CDC using Change Tracking',
    schedule_interval='*/30 * * * *',  # Every 30 minutes
    catchup=False,
    default_args=default_args,
    tags=['sql-server', 'cdc', 'real-time', 'change-tracking'],
    max_active_runs=1,
) as dag:

    # Get last synchronized version
    get_watermark = PythonOperator(
        task_id='get_last_sync_version',
        python_callable=get_last_sync_version
    )

    # Extract changes from SQL Server
    extract_changes = DataflowStartFlexTemplateOperator(
        task_id='extract_sqlserver_changes',
        project_id=PROJECT_ID,
        location=REGION,
        body={
            'launchParameter': {
                'jobName': f'sqlserver-cdc-{datetime.now().strftime("%Y%m%d-%H%M%S")}',
                'containerSpecGcsPath': f'{GCS_BUCKET}/templates/jdbc-change-tracking-template.json',
                'environment': {
                    'serviceAccountEmail': f'dataflow-sa@{PROJECT_ID}.iam.gserviceaccount.com',
                    'tempLocation': f'{GCS_BUCKET}/temp/',
                    'maxWorkers': '10',
                    'numWorkers': '2',
                },
                'parameters': {
                    'jdbcUrl': 'jdbc:sqlserver://sqlserver.internal:1433;database=ProductionDB',
                    'secretName': 'sqlserver-jdbc-credentials',
                    'changeTrackingTables': ','.join(CHANGE_TRACKED_TABLES),
                    'lastSyncVersion': '{{ task_instance.xcom_pull(key="last_sync_version") }}',
                    'outputPath': f'{GCS_BUCKET}/sqlserver/change-tracking/{{{{ds}}}}/{{{{ts_nodash}}}}/changes.parquet',
                    'outputFormat': 'PARQUET'
                }
            }
        }
    )

    # Load to bronze layer
    load_bronze = BigQueryInsertJobOperator(
        task_id='load_changes_to_bronze',
        configuration={
            'query': {
                'query': f'''
                    CREATE OR REPLACE EXTERNAL TABLE `{PROJECT_ID}.{BRONZE_DATASET}.change_tracking_staging`
                    OPTIONS (
                        format = 'PARQUET',
                        uris = ['{GCS_BUCKET}/sqlserver/change-tracking/{{{{ds}}}}/*/*.parquet']
                    );
                ''',
                'useLegacySql': False
            }
        }
    )

    # Apply changes to each silver table
    for table in CHANGE_TRACKED_TABLES:
        apply_changes = BigQueryInsertJobOperator(
            task_id=f'apply_changes_{table}',
            configuration={
                'query': {
                    'query': f'''
                        -- Apply INSERT, UPDATE, DELETE based on change tracking
                        MERGE INTO `{PROJECT_ID}.{SILVER_DATASET}.{table}` AS target
                        USING (
                            SELECT *
                            FROM `{PROJECT_ID}.{BRONZE_DATASET}.change_tracking_staging`
                            WHERE table_name = '{table}'
                        ) AS source
                        ON target.id = source.id

                        -- Handle updates
                        WHEN MATCHED AND source.change_type = 'UPDATE' THEN
                            UPDATE SET *

                        -- Handle deletes (soft delete)
                        WHEN MATCHED AND source.change_type = 'DELETE' THEN
                            UPDATE SET
                                is_deleted = TRUE,
                                deleted_at = CURRENT_TIMESTAMP()

                        -- Handle inserts
                        WHEN NOT MATCHED AND source.change_type IN ('INSERT', 'UPDATE') THEN
                            INSERT *;
                    ''',
                    'useLegacySql': False
                }
            }
        )

        # Connect tasks
        load_bronze >> apply_changes

    # Update watermark after successful processing
    update_watermark = PythonOperator(
        task_id='update_sync_watermark',
        python_callable=update_sync_version
    )

    # Define DAG flow
    get_watermark >> extract_changes >> load_bronze >> update_watermark
