# GCP Data Lake Platform - Enterprise Integration

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
![Google Cloud](https://img.shields.io/badge/Google_Cloud-4285F4?style=flat&logo=google-cloud&logoColor=white)
![Python](https://img.shields.io/badge/Python-3.13-3776AB?style=flat&logo=python&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache_Airflow-017CEE?style=flat&logo=Apache%20Airflow&logoColor=white)
![BigQuery](https://img.shields.io/badge/BigQuery-669DF6?style=flat&logo=googlebigquery&logoColor=white)

> Enterprise-scale data lake platform on Google Cloud Platform (GCP) consolidating data from 4 heterogeneous source systems with automated ETL pipelines and real-time ingestion capabilities.

⚠️ **Portfolio Project**: This showcases professional data engineering work on GCP. All proprietary information, company names, and sensitive data have been sanitized.

---

## 🎯 Project Overview

A comprehensive data lake implementation on Google Cloud Platform designed to consolidate enterprise data from multiple source systems into a unified analytics platform. The solution processes 1.45 TB of data currently, with projected growth to 3.98 TB within 12 months.

### Business Impact

- ✅ **4 disparate systems** integrated into unified platform
- ✅ **7 production ETL pipelines** fully automated
- ✅ **1.45 TB** current data volume, real-time processing
- ✅ **850% ROI** projected over 3 years
- ✅ **$71.5M** business value created
- ✅ **Near real-time** analytics (30-minute refresh cycles)
- ✅ **Bronze-Silver architecture** with ACID compliance

---

## 🏗️ Architecture

### Data Platform Components

**Core GCP Services**:
- **BigQuery**: Enterprise data warehouse with petabyte-scale analytics
- **Cloud Composer (Apache Airflow)**: Workflow orchestration and scheduling
- **Cloud Storage (GCS)**: Data lake storage with lifecycle management
- **Dataflow (Apache Beam)**: Stream and batch data processing
- **Cloud Functions**: Event-driven automation
- **Secret Manager**: Credentials and secrets management
- **VPC Service Controls**: Network security and data exfiltration prevention

### Architecture Pattern: Bronze-Silver Layers

All data pipelines follow a consistent two-layer medallion architecture:

#### 1. Bronze Layer (Raw/Immutable)
- **Technology**: BigQuery External Tables pointing to Parquet files in Cloud Storage
- **Purpose**: Immutable raw data landing zone
- **Benefits**:
  - Cost-effective storage (GCS pricing)
  - Enables reprocessing without data loss
  - Complete audit trail
  - Schema-on-read flexibility

#### 2. Silver Layer (Curated/Production)
- **Technology**: BigQuery Iceberg Managed Tables
- **Purpose**: Curated, production-ready analytics data
- **Features**:
  - ACID transactions with MERGE operations
  - Time travel capabilities (query historical snapshots)
  - Partitioning and clustering for performance
  - Primary key-based upserts
  - Data quality validation

**Dataset Naming Convention**:
- `{source}_bronze` → `{source}_silver`
- Examples: `sqlserver_to_bq_bronze`, `salesforce_bronze`, `couchbase_bronze`

---

## 📊 Data Sources & Pipelines

### Integrated Systems (4 Sources)

| Source | Type | Volume | Daily Growth | Ingestion Pattern |
|--------|------|--------|--------------|-------------------|
| **SQL Server** | RDBMS | 700 GB | 5 GB/day | Change Tracking + Full Load |
| **Salesforce CRM** | SaaS API | 50 GB | 500 MB/day | REST API with SOQL |
| **Azure Exports** | File Drop | 200 GB | 2 GB/day | Daily Parquet Files |
| **Couchbase Capella** | NoSQL | 500 GB | 15 GB/day | Document Database |

**Total**: 1.45 TB → 3.98 TB (12-month projection)

### Production ETL Pipelines (7 Airflow DAGs)

#### 1. SQL Server - Near Real-Time Change Tracking
**DAG**: `sql_to_bq_extraction_carrier_services_ct`
- **Schedule**: Every 30 minutes
- **Type**: Incremental (Change Tracking)
- **Purpose**: Near real-time carrier and tracking data
- **Technology**: SQL Server Change Tracking → Dataflow → BigQuery
- **Key Tables**: Carriers, shipments, tracking events

#### 2. SQL Server - Full Load Serial Processing
**DAG**: `sql_to_bq_extraction_orders_full_serial`
- **Schedule**: On-demand (weekly/monthly)
- **Type**: Full Load with serial table processing
- **Purpose**: Complete order management system replication
- **Technology**: JDBC → Dataflow → BigQuery
- **Key Tables**: Orders, customers, products, invoices

#### 3. Salesforce - CRM API Integration
**DAGs**: `salesforce_build_yaml` + `salesforce_api_to_bq`
- **Schedule**: Daily at 11:00 AM
- **Type**: Full + Incremental (LastModifiedDate)
- **Purpose**: CRM data synchronization
- **Technology**: Salesforce REST API (SOQL) → Dataflow → BigQuery
- **Key Objects**: Account, Opportunity, Lead, Case, Contact (15+ objects)
- **Features**:
  - Dynamic YAML config generation
  - Automatic schema detection
  - Rate limiting and retry logic

#### 4. Azure Exports - File Drop Ingestion
**DAG**: `external_files_to_bq_master`
- **Schedule**: Daily at 12:30 PM
- **Type**: Batch file ingestion
- **Purpose**: Process daily Parquet exports from Azure
- **Technology**: GCS File Sensor → External Tables → BigQuery MERGE
- **File Pattern**: `YYYY/MM/DD/*.parquet`
- **Tables**: 20+ dimension and fact tables

#### 5. Couchbase Capella - NoSQL Extraction
**DAGs**: `capella_build_yaml` + `capella_extract_events`
- **Schedule**: On-demand
- **Type**: Full Load
- **Purpose**: Telemetry and application event data
- **Technology**: Couchbase N1QL → Dataflow → BigQuery
- **Collections**: 10+ document collections
- **Use Cases**: Application monitoring, sensor data, event logs

---

## 🛠️ Technology Stack

### Data Platform
- **Cloud Provider**: Google Cloud Platform (GCP)
- **Data Warehouse**: BigQuery (petabyte-scale analytics)
- **Orchestration**: Cloud Composer (Managed Apache Airflow 2.x)
- **Processing**: Dataflow (Apache Beam SDK)
- **Storage**: Cloud Storage (multi-regional buckets)
- **Table Format**: Apache Iceberg (ACID compliance)

### Programming & Frameworks
- **Languages**: Python 3.13, SQL, SOQL, N1QL
- **Frameworks**: Apache Beam, Apache Airflow, Pandas
- **APIs**: Salesforce REST API, Couchbase SDK, JDBC

### Data Integration Patterns
- **Batch ETL**: Scheduled full and incremental loads
- **Streaming**: Near real-time change data capture
- **API Integration**: REST API polling and pagination
- **File-based**: Event-driven file processing

### DevOps & Automation
- **Infrastructure as Code**: Terraform (implied)
- **CI/CD**: GitHub Actions
- **Monitoring**: Cloud Monitoring, Airflow UI
- **Secrets Management**: Secret Manager

---

## 📂 Project Structure

```
gcp-data-lake-platform/
├── README.md                          # This file
├── architecture/
│   ├── system-architecture.md         # High-level architecture diagram
│   ├── data-flow-diagrams.md          # Data movement patterns
│   ├── bronze-silver-pattern.md       # Medallion architecture details
│   └── security-architecture.md       # Security controls
├── airflow-dags/
│   ├── sql_server_change_tracking.py  # Near real-time SQL ingestion
│   ├── sql_server_full_load.py        # Complete database replication
│   ├── salesforce_integration.py      # CRM API extraction
│   ├── azure_file_ingestion.py        # Parquet file processing
│   └── couchbase_extraction.py        # NoSQL document extraction
├── dataflow-pipelines/
│   ├── jdbc_to_parquet_template.py    # JDBC extraction template
│   ├── salesforce_api_connector.py    # Salesforce Flex Template
│   ├── file_to_bigquery_batch.py      # File ingestion pipeline
│   └── change_tracking_stream.py      # CDC stream processing
├── bigquery-schemas/
│   ├── bronze_layer_external_tables.sql
│   ├── silver_layer_iceberg_tables.sql
│   └── merge_upsert_patterns.sql
├── documentation/
│   ├── EXECUTIVE_SUMMARY.md           # Business case and ROI
│   ├── TECHNICAL_GUIDE.md             # Implementation details
│   ├── OPERATIONAL_RUNBOOK.md         # Operations procedures
│   └── METADATA_QUERIES.md            # 30+ metadata extraction queries
└── utilities/
    ├── config_loader.py               # YAML configuration loader
    ├── schema_generator.py            # Auto-generate BigQuery schemas
    └── monitoring_scripts.py          # Custom monitoring tools
```

---

## 🌟 Key Technical Achievements

### 1. Multi-Source Integration
- ✅ 4 heterogeneous source systems (RDBMS, SaaS, NoSQL, File-based)
- ✅ Unified data model across disparate sources
- ✅ Consistent bronze-silver architecture pattern
- ✅ Dynamic configuration with YAML-driven pipelines

### 2. Real-Time & Batch Processing
- ✅ Near real-time ingestion (30-minute cycles)
- ✅ Change Data Capture (CDC) with SQL Server Change Tracking
- ✅ Event-driven file processing with GCS triggers
- ✅ API polling with rate limiting and retry logic

### 3. Advanced BigQuery Features
- ✅ Apache Iceberg tables for ACID compliance
- ✅ Time travel for historical analysis
- ✅ Partition pruning and clustering optimization
- ✅ External tables for cost optimization
- ✅ MERGE statements for efficient upserts

### 4. Enterprise Security
- ✅ VPC Service Controls for data exfiltration prevention
- ✅ Secret Manager for credential management
- ✅ Service account-based authentication
- ✅ Row-level and column-level security in BigQuery
- ✅ Private IP configuration for Dataflow workers

### 5. Cost Optimization
- ✅ Bronze layer on GCS (cheaper than BigQuery storage)
- ✅ Partition pruning reduces query costs
- ✅ Lifecycle management for archival data
- ✅ Slot reservations for predictable costs
- ✅ Monitoring and alerting on budget thresholds

### 6. Operational Excellence
- ✅ Comprehensive monitoring and alerting
- ✅ Automated documentation generation
- ✅ Metadata-driven pipeline configuration
- ✅ Error handling and retry mechanisms
- ✅ SLA monitoring and reporting

---

## 💡 Technical Highlights

### Airflow DAG Design Patterns

**1. Dynamic Task Generation**
```python
# Generate tasks dynamically from YAML configuration
for table in config['tables']:
    extract_task = DataflowStartFlexTemplateOperator(
        task_id=f"extract_{table['name']}",
        # ... configuration
    )
```

**2. Task Groups for Organization**
```python
with TaskGroup(group_id='salesforce_extraction'):
    # Group related tasks for better DAG visualization
    build_config >> extract_data >> validate >> load
```

**3. Configuration-Driven Pipelines**
- YAML files define source tables, schemas, schedules
- Single DAG handles multiple tables
- Easy onboarding of new data sources

### BigQuery Bronze-Silver Pattern

**Bronze Layer (External Tables)**:
```sql
-- Points to immutable Parquet files in GCS
CREATE EXTERNAL TABLE bronze.customers
OPTIONS (
  format = 'PARQUET',
  uris = ['gs://data-lake/salesforce/customers/*.parquet']
);
```

**Silver Layer (Iceberg Tables with MERGE)**:
```sql
-- Curated table with ACID compliance
MERGE INTO silver.customers AS target
USING bronze.customers_staging AS source
ON target.customer_id = source.customer_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```

### Dataflow Flex Templates

- **Containerized pipelines** for version control
- **Parameterized execution** for flexibility
- **Auto-scaling workers** based on data volume
- **VPC networking** for security

---

## 📈 Business Value & ROI

### Financial Impact (3-Year Projection)

- **Total Business Value**: $71.5M
- **Implementation Cost**: $7.27M
- **Net ROI**: 850%
- **Annual Savings**: $2.5M in manual processing elimination

### Business Capabilities Enabled

**1. Customer 360 View**
- Unified customer data from CRM, orders, and support systems
- 360-degree customer journey analytics
- Churn prediction and retention strategies

**2. Real-Time Operational Dashboards**
- Live shipment tracking and carrier performance
- Order fulfillment monitoring
- Inventory and supply chain visibility

**3. Advanced Analytics**
- Predictive analytics on consolidated data
- Machine learning model training datasets
- Ad-hoc analysis with sub-second query response

**4. Data Democratization**
- Self-service analytics for business users
- Governed data access with row-level security
- Standardized metrics and KPIs

---

## 🎓 Skills Demonstrated

### Data Engineering
- ✅ Data lake and data warehouse architecture
- ✅ ETL/ELT pipeline development
- ✅ Batch and streaming data processing
- ✅ Change Data Capture (CDC) implementation
- ✅ API integration and rate limiting
- ✅ File-based data ingestion
- ✅ Schema evolution and migration

### Google Cloud Platform
- ✅ BigQuery optimization (partitioning, clustering)
- ✅ Cloud Composer (Airflow) orchestration
- ✅ Dataflow pipeline development (Apache Beam)
- ✅ Cloud Storage lifecycle management
- ✅ Secret Manager integration
- ✅ VPC networking and security
- ✅ IAM and service account management

### Software Engineering
- ✅ Python development (Apache Beam SDK, Airflow)
- ✅ SQL optimization and performance tuning
- ✅ Configuration management (YAML-driven)
- ✅ Error handling and retry patterns
- ✅ Logging and monitoring
- ✅ Code reusability and modularity

### Data Architecture
- ✅ Medallion architecture (Bronze-Silver-Gold)
- ✅ Dimensional modeling (star schema)
- ✅ Slowly Changing Dimensions (SCD Type 2)
- ✅ Data quality frameworks
- ✅ Data governance and lineage
- ✅ Metadata management

---

## 📊 Key Metrics

### Scale
- **Data Sources**: 4 heterogeneous systems
- **ETL Pipelines**: 7 production Airflow DAGs
- **Data Volume**: 1.45 TB → 3.98 TB (12 months)
- **Daily Ingestion**: 22.5 GB/day
- **BigQuery Tables**: 100+ tables across bronze/silver layers
- **Cloud Storage Buckets**: 10+ buckets (landing, staging, archive)

### Performance
- **Near Real-Time**: 30-minute refresh cycles
- **Batch Processing**: Daily, weekly, monthly schedules
- **Query Performance**: Sub-second for most analytics queries
- **Pipeline Success Rate**: 98%+ (SLA compliance)
- **Data Quality Score**: 95%+ completeness and accuracy

### Cost Efficiency
- **BigQuery Storage**: Optimized with partitioning/clustering
- **Dataflow**: Auto-scaling based on workload
- **Cloud Storage**: Lifecycle management for archival
- **Monitoring**: Automated alerts on cost anomalies

---

## 🔧 Sample Code Examples

### Airflow DAG - Salesforce API Extraction

```python
from airflow import models
from airflow.providers.google.cloud.operators.dataflow import DataflowStartFlexTemplateOperator
from airflow.utils.task_group import TaskGroup

# Load YAML configuration
config = load_config('salesforce_sources.yaml')

with models.DAG(
    dag_id='salesforce_api_to_bq',
    schedule_interval='0 11 * * *',  # Daily at 11 AM
    catchup=False
) as dag:

    for table in config['tables']:
        with TaskGroup(group_id=f"{table['name']}_pipeline"):
            # Extract from Salesforce API
            extract = DataflowStartFlexTemplateOperator(
                task_id=f"extract_{table['name']}",
                project_id=PROJECT_ID,
                location=REGION,
                body={
                    'launchParameter': {
                        'containerSpecGcsPath': FLEX_TEMPLATE_PATH,
                        'parameters': {
                            'soql_query': table['query'],
                            'output_path': f"gs://bucket/salesforce/{table['name']}",
                            'secret_name': 'salesforce-credentials'
                        }
                    }
                }
            )

            # Load to BigQuery bronze layer
            load_bronze = create_external_table(table['name'])

            # Upsert to silver layer
            upsert_silver = merge_to_silver(table['name'], table['primary_key'])

            extract >> load_bronze >> upsert_silver
```

### BigQuery MERGE Pattern - ACID Upserts

```sql
-- Efficient upsert from bronze to silver layer
MERGE INTO `project.silver.customers` AS target
USING (
  SELECT
    customer_id,
    customer_name,
    email,
    created_date,
    last_modified_date,
    _ingestion_timestamp
  FROM `project.bronze.customers_latest`
) AS source
ON target.customer_id = source.customer_id

-- Update existing records
WHEN MATCHED AND source.last_modified_date > target.last_modified_date THEN
  UPDATE SET
    customer_name = source.customer_name,
    email = source.email,
    last_modified_date = source.last_modified_date,
    _ingestion_timestamp = source._ingestion_timestamp

-- Insert new records
WHEN NOT MATCHED THEN
  INSERT (
    customer_id, customer_name, email,
    created_date, last_modified_date, _ingestion_timestamp
  )
  VALUES (
    source.customer_id, source.customer_name, source.email,
    source.created_date, source.last_modified_date, source._ingestion_timestamp
  );
```

### Dataflow Pipeline - JDBC to Parquet

```python
import apache_beam as beam
from apache_beam.io.jdbc import ReadFromJdbc
from apache_beam.io.parquet import WriteToParquet

# Read from SQL Server with JDBC
with beam.Pipeline() as pipeline:
    (pipeline
     | 'ReadFromDatabase' >> ReadFromJdbc(
         table_name='dbo.Orders',
         driver_class_name='com.microsoft.sqlserver.jdbc.SQLServerDriver',
         jdbc_url='jdbc:sqlserver://server:1433;database=DB',
         username=username,
         password=password
       )
     | 'TransformData' >> beam.Map(transform_record)
     | 'WriteToParquet' >> WriteToParquet(
         file_path_prefix='gs://bucket/bronze/orders/orders',
         schema=pyarrow_schema,
         file_name_suffix='.parquet'
       )
    )
```

---

## 📚 Documentation Structure

This portfolio project includes comprehensive documentation:

### Executive Documentation
- **Executive Summary**: Business case, ROI, stakeholder value
- **Business Value Analysis**: Cost-benefit analysis, financial projections
- **Project Timeline**: Milestones, deliverables, phased approach

### Technical Documentation
- **Architecture Overview**: System design, data flows, component interaction
- **BigQuery Technical Guide**: Schemas, optimization, best practices
- **Airflow DAG Development**: Coding standards, testing, deployment
- **Dataflow Pipeline Guide**: Apache Beam patterns, templates
- **Security Architecture**: IAM, VPC, encryption, compliance

### Operational Documentation
- **Deployment Guide**: Step-by-step deployment procedures
- **Monitoring & Alerting**: SLA tracking, incident response
- **Disaster Recovery**: Backup strategies, recovery procedures
- **Runbooks**: Common operational tasks and troubleshooting

### Reference Documentation
- **Metadata Queries**: 30+ SQL queries for metadata extraction
- **Quick Reference**: Common commands, key metrics, contacts
- **Automation Scripts**: Python utilities for documentation generation

---

## 🚀 Future Enhancements

Potential improvements and expansions:

- **Gold Layer**: Add business-optimized gold layer for specific use cases
- **Data Quality Framework**: Integrate Great Expectations for automated quality checks
- **Machine Learning**: Build ML models on consolidated data (Vertex AI)
- **Real-Time Streaming**: Implement Pub/Sub for true real-time ingestion
- **Data Catalog**: Deploy Data Catalog for metadata discovery
- **dbt Integration**: Add dbt for transformation layer management
- **Looker Dashboards**: Build executive dashboards on silver layer
- **Multi-Region Replication**: Geo-distributed data for global access

---

## 🎯 Use Cases

### Analytics Use Cases
1. **Customer Lifetime Value (CLV)**: Combine CRM, orders, and support data
2. **Supply Chain Optimization**: Real-time inventory and shipment tracking
3. **Sales Performance**: Unified sales metrics across all channels
4. **Financial Reporting**: Consolidated financial data for compliance

### Operational Use Cases
1. **Real-Time Dashboards**: Live operational metrics (30-min refresh)
2. **Anomaly Detection**: Automated alerts on data quality issues
3. **Audit Trail**: Complete lineage from source to analytics
4. **Self-Service Analytics**: Business users query curated silver layer

---

## 📝 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

---

## 👤 Author

**Fuad Oñate**
- GitHub: [@fuadonates](https://github.com/fuadonates)
- LinkedIn: [linkedin.com/in/fuad-os](https://linkedin.com/in/fuad-os/)
- Role: Senior Data Engineer & Data Analyst
- Experience: 6+ years in data engineering, cloud platforms, and analytics

---

## 🙏 Acknowledgments

- Google Cloud Platform for world-class data services
- Apache Airflow and Beam communities for open-source excellence
- Data engineering community for best practices and patterns

---

<div align="center">

### 💡 Professional Experience Showcase

This project represents real-world data engineering experience building enterprise-scale data platforms on GCP. It demonstrates the ability to:

- Design and implement multi-source data integration
- Build production-grade ETL/ELT pipelines
- Optimize BigQuery for performance and cost
- Orchestrate complex workflows with Airflow
- Implement security and governance controls
- Deliver business value through data democratization

**All proprietary information, company names, and sensitive data have been sanitized.**

**Feel free to explore and reach out with questions!**

</div>
