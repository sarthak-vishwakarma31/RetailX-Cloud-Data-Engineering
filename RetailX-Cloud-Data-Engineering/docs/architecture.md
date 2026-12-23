# RetailX – AWS Architecture Documentation

## 1. Architecture Overview

RetailX uses AWS managed services to build a cloud-based retail data engineering pipeline.

The architecture is divided into five stages:

1. Data ingestion
2. Data processing
3. Data warehousing
4. Workflow automation
5. Monitoring and notifications

## 2. AWS Services

| Service | Responsibility |
|---|---|
| Amazon S3 | Stores raw, processed, curated and quarantine data |
| AWS Glue Crawlers | Discover dataset schemas and create catalog tables |
| AWS Glue ETL | Executes PySpark transformations |
| Amazon Athena | SQL-based analytical processing |
| AWS Lambda | Receives S3 event notifications and starts workflows |
| AWS Step Functions | Coordinates pipeline execution |
| Amazon SNS | Sends success and failure notifications |

## 3. Data Flow

### Stage 1: Data Ingestion

Source datasets are uploaded to Amazon S3 under separate folders:

- raw/sales/
- raw/customers/
- raw/products/
- raw/product_updates/
- raw/stores/
- raw/suppliers/
- raw/inventory_movements/
- raw/customer_activity/

### Stage 2: Data Processing

AWS Glue Crawlers discover the source schemas and register tables in the Glue Data Catalog.

The PySpark ETL job reads the source datasets, performs cleaning and transformations, and writes processed data in Parquet format.

### Stage 3: Data Quality

The cleaning process identifies duplicate transaction IDs, conflicting records and invalid numeric values.

Accepted records are stored separately from quarantined records and rejected duplicates.

A reconciliation summary records the processing counts.

### Stage 4: Data Warehouse

Amazon Athena is used to create analytical tables.

The warehouse follows a dimensional model with a central sales fact table and supporting dimension tables.

Product history is maintained using SCD Type 2.

### Stage 5: Automation

An S3 object-created event invokes the Lambda function.

Lambda starts the Step Functions state machine, which executes the Glue ETL job.

SNS publishes success or failure notifications.

## 4. Storage Organisation

S3 bucket: retailx-project-2026-data

Main folders:

- raw/
- processed/
- curated/
- quarantine/
- reconciliation/
- athena_results/
- pipeline_triggers/

## 5. Data Warehouse Grain

The grain of the sales fact table is one accepted sales transaction record per transaction ID.

The final fact table is named fact_sales_final.

## 6. Design Decisions and Trade-offs

- Parquet is used for efficient analytical storage.
- Athena avoids maintaining a separate database server but does not satisfy the Oracle SQL/PLSQL requirement.
- SCD Type 2 preserves historical product information at the cost of additional dimension records.
- Lambda and Step Functions provide event-driven automation without maintaining an always-running server.
- Quarantine separates problematic records from accepted data.

## 7. Current Limitations

- QuickSight dashboard is not yet implemented.
- Full schema evolution and safe retry behaviour require further incident testing.
- The pipeline currently uses overwrite operations in some output locations, so production-grade atomic commits and rollback are not yet demonstrated.