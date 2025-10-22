# Bronze-Silver Architecture Pattern

## Overview

The Bronze-Silver medallion architecture is a data lake design pattern that provides a systematic approach to building a reliable, scalable data platform. This implementation on Google Cloud Platform combines cost efficiency with ACID compliance.

---

## Architecture Layers

### Bronze Layer - Raw/Immutable Zone

**Technology**: BigQuery External Tables pointing to Parquet files in Cloud Storage

**Purpose**: Land and preserve raw data exactly as received from source systems

**Characteristics**:
- **Immutable**: Never modified or deleted (append-only)
- **Complete History**: Full audit trail of all data received
- **Schema-on-Read**: Flexible schema handling
- **Cost-Effective**: Stored in GCS (cheaper than BigQuery native)
- **Reprocessable**: Can reprocess silver layer without re-extracting from sources

**Implementation**:
```sql
-- Bronze layer external table pointing to Parquet files
CREATE EXTERNAL TABLE `project.salesforce_bronze.Account`
OPTIONS (
  format = 'PARQUET',
  uris = ['gs://data-lake/salesforce/Account/*/*.parquet'],
  hive_partition_uri_prefix = 'gs://data-lake/salesforce/Account/',
  require_hive_partition_filter = FALSE
);
```

**Storage Pattern**:
```
gs://data-lake-landing/
├── salesforce/
│   ├── Account/
│   │   ├── 2025-01-01/data.parquet
│   │   ├── 2025-01-02/data.parquet
│   │   └── 2025-01-03/data.parquet
│   └── Opportunity/
├── sqlserver/
│   ├── Orders/
│   └── Customers/
└── azure-exports/
    └── dim_product/
```

**Benefits**:
- **Cost**: GCS storage is ~75% cheaper than BigQuery storage
- **Recovery**: Can rebuild silver layer from bronze without re-extraction
- **Compliance**: Immutable audit trail for regulatory requirements
- **Debugging**: Access raw data for troubleshooting

---

### Silver Layer - Curated/Production Zone

**Technology**: BigQuery Native Tables (Apache Iceberg format)

**Purpose**: Production-ready, curated, and validated data

**Characteristics**:
- **ACID Compliance**: Atomic transactions via MERGE operations
- **Time Travel**: Query historical snapshots (up to 7 days by default)
- **Optimized**: Partitioned and clustered for performance
- **Validated**: Data quality checks applied
- **Deduplicated**: Primary key enforcement via upserts
- **SCD Type 2**: Slowly Changing Dimensions support

**Implementation**:
```sql
-- Silver layer native table with optimizations
CREATE TABLE `project.salesforce_silver.Account` (
  Id STRING NOT NULL,
  Name STRING,
  Industry STRING,
  BillingCity STRING,
  CreatedDate TIMESTAMP,
  LastModifiedDate TIMESTAMP,
  _ingestion_timestamp TIMESTAMP,
  _is_deleted BOOLEAN DEFAULT FALSE,
  _deleted_at TIMESTAMP
)
PARTITION BY DATE(LastModifiedDate)
CLUSTER BY Industry, BillingCity
OPTIONS (
  description = 'Salesforce Account - Production curated data'
);

-- ACID upsert from bronze to silver
MERGE INTO `project.salesforce_silver.Account` AS target
USING `project.salesforce_bronze.Account` AS source
ON target.Id = source.Id

WHEN MATCHED AND source.LastModifiedDate > target.LastModifiedDate THEN
  UPDATE SET
    Name = source.Name,
    Industry = source.Industry,
    BillingCity = source.BillingCity,
    LastModifiedDate = source.LastModifiedDate,
    _ingestion_timestamp = CURRENT_TIMESTAMP()

WHEN NOT MATCHED THEN
  INSERT (
    Id, Name, Industry, BillingCity,
    CreatedDate, LastModifiedDate, _ingestion_timestamp
  )
  VALUES (
    source.Id, source.Name, source.Industry, source.BillingCity,
    source.CreatedDate, source.LastModifiedDate, CURRENT_TIMESTAMP()
  );
```

**Benefits**:
- **Performance**: Sub-second queries with partitioning/clustering
- **Reliability**: ACID guarantees prevent partial updates
- **Consistency**: Single source of truth for analytics
- **Auditability**: Time travel for historical analysis

---

## Data Flow Pattern

### Batch Ingestion Flow

```
Source System
    ↓
[Extraction Layer]
    ↓ (Dataflow/Airflow)
Cloud Storage (Parquet)
    ↓
BigQuery External Table (Bronze)
    ↓ (SQL MERGE)
BigQuery Native Table (Silver)
    ↓
Analytics/BI Tools
```

### Near Real-Time Flow (Change Tracking)

```
Source System (CDC enabled)
    ↓
[Change Detection]
    ↓ (Dataflow streaming)
Cloud Storage (Parquet micro-batches)
    ↓ (Every 30 min)
Bronze External Table
    ↓ (MERGE with change_type)
Silver Native Table (INSERT/UPDATE/DELETE)
    ↓
Real-Time Dashboards
```

---

## Example: Salesforce to BigQuery

### Step 1: Extract to Cloud Storage (Bronze)

**Airflow Task**:
```python
extract = DataflowStartFlexTemplateOperator(
    task_id='extract_salesforce_account',
    parameters={
        'soql_query': 'SELECT Id, Name, Industry FROM Account',
        'output_path': 'gs://lake/salesforce/Account/{{ ds }}/data.parquet'
    }
)
```

**Result**: Parquet file in GCS at `gs://lake/salesforce/Account/2025-01-15/data.parquet`

### Step 2: Create Bronze External Table

```sql
CREATE OR REPLACE EXTERNAL TABLE `project.salesforce_bronze.Account`
OPTIONS (
  format = 'PARQUET',
  uris = ['gs://lake/salesforce/Account/*/*.parquet']
);
```

**Result**: Can query raw data with `SELECT * FROM salesforce_bronze.Account`

### Step 3: Upsert to Silver Layer

```sql
MERGE INTO `project.salesforce_silver.Account` AS target
USING `project.salesforce_bronze.Account` AS source
ON target.Id = source.Id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```

**Result**: Deduplicated, production-ready data in silver layer

---

## Dataset Organization

```
project-id/
├── salesforce_bronze/          # External tables → GCS
│   ├── Account
│   ├── Opportunity
│   └── Lead
├── salesforce_silver/          # Native tables (Iceberg)
│   ├── Account
│   ├── Opportunity
│   └── Lead
├── sqlserver_bronze/
│   ├── Orders
│   └── Customers
├── sqlserver_silver/
│   ├── Orders
│   └── Customers
└── metadata/                    # Tracking and monitoring
    ├── pipeline_runs
    ├── data_quality_checks
    └── change_tracking_watermark
```

---

## Advanced Patterns

### 1. Slowly Changing Dimensions (SCD Type 2)

Track historical changes by adding versioning columns:

```sql
CREATE TABLE `project.salesforce_silver.Account_scd2` (
  Id STRING,
  Name STRING,
  Industry STRING,
  -- SCD Type 2 columns
  valid_from TIMESTAMP,
  valid_to TIMESTAMP,
  is_current BOOLEAN,
  version_number INT64,
  PRIMARY KEY (Id, version_number) NOT ENFORCED
);
```

### 2. Soft Deletes

Mark deletions instead of physical removal:

```sql
-- Handle deletes from CDC
WHEN MATCHED AND source.change_type = 'DELETE' THEN
  UPDATE SET
    _is_deleted = TRUE,
    _deleted_at = CURRENT_TIMESTAMP();
```

### 3. Data Quality Metadata

Enrich with quality indicators:

```sql
CREATE TABLE `project.salesforce_silver.Account` (
  -- Business columns
  Id STRING,
  Name STRING,

  -- Quality metadata
  _data_quality_score FLOAT64,
  _completeness_score FLOAT64,
  _validation_errors ARRAY<STRUCT<field STRING, error STRING>>,
  _ingestion_timestamp TIMESTAMP
);
```

---

## Cost Optimization

### Bronze Layer Savings

**Storage Cost Comparison** (per TB/month):
- BigQuery Storage: $20/TB
- Cloud Storage Standard: $20/TB
- Cloud Storage Nearline: $10/TB (for archival)

**Strategy**: Store raw data in GCS, only maintain recent bronze external tables

### Silver Layer Optimization

**Partitioning** reduces query costs:
```sql
PARTITION BY DATE(created_date)  -- Only scan relevant partitions
CLUSTER BY customer_id, region   -- Further reduce scanned data
```

**Impact**:
- Without partitioning: Query scans 1 TB = $5
- With partitioning: Query scans 10 GB = $0.05 (100x cheaper)

---

## Monitoring & Observability

### Bronze Layer Health Checks

```sql
-- Check bronze data freshness
SELECT
  table_name,
  MAX(_FILE_NAME) AS latest_file,
  MAX(ingestion_timestamp) AS latest_data,
  TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(ingestion_timestamp), HOUR) AS hours_since_update
FROM `project.salesforce_bronze.Account`
GROUP BY table_name
HAVING hours_since_update > 24;  -- Alert if > 24 hours
```

### Silver Layer Quality Metrics

```sql
-- Data quality dashboard
SELECT
  'Account' AS table_name,
  COUNT(*) AS total_records,
  COUNT(DISTINCT Id) AS unique_keys,
  COUNTIF(Id IS NULL) AS null_keys,
  COUNTIF(Name IS NULL) / COUNT(*) * 100 AS name_null_pct,
  MIN(LastModifiedDate) AS oldest_record,
  MAX(LastModifiedDate) AS newest_record
FROM `project.salesforce_silver.Account`;
```

---

## Best Practices

### 1. Naming Conventions
- Bronze: `{source}_bronze.{table_name}`
- Silver: `{source}_silver.{table_name}`
- Always include source system in dataset name

### 2. Metadata Columns
Always include in silver layer:
```sql
_ingestion_timestamp TIMESTAMP,
_source_file STRING,
_pipeline_run_id STRING,
_is_deleted BOOLEAN
```

### 3. Idempotency
- Use MERGE instead of INSERT for upserts
- Include primary keys in all tables
- Enable pipeline reruns without duplicates

### 4. Data Retention
- Bronze: 90 days in standard storage, then move to nearline
- Silver: Partition by date, expire old partitions (e.g., 3 years)
- Archive critical data to coldline storage

### 5. Access Control
```sql
-- Bronze: Limited access (data engineers only)
GRANT `roles/bigquery.dataViewer`
ON TABLE `project.salesforce_bronze.Account`
TO 'group:data-engineering@company.com';

-- Silver: Broad access (analysts, BI tools)
GRANT `roles/bigquery.dataViewer`
ON SCHEMA `project.salesforce_silver`
TO 'group:analysts@company.com';
```

---

## Conclusion

The Bronze-Silver architecture provides:

✅ **Cost Efficiency**: GCS storage for raw data
✅ **ACID Compliance**: Reliable silver layer with MERGE operations
✅ **Reprocessability**: Bronze enables silver layer rebuilds
✅ **Performance**: Partitioning and clustering optimize queries
✅ **Auditability**: Complete data lineage and history
✅ **Scalability**: Handles petabyte-scale data volumes

This pattern is production-proven and forms the foundation of modern data lake architectures on GCP.
