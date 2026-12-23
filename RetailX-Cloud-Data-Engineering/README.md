# RetailX – Cloud Data Engineering Project

## 1. Project Overview

RetailX is an end-to-end cloud data engineering project built on Amazon Web Services (AWS). The project processes retail sales and operational data, performs data cleaning and transformation, builds an analytical data warehouse, and automates pipeline execution.

The solution focuses on data quality, reliable processing, analytics and cloud workflow automation.

## 2. Technology Stack

- Amazon S3 – Cloud storage
- AWS Glue – Data cataloging and ETL processing
- PySpark – Data transformation and cleaning
- Amazon Athena – SQL analytics and data warehouse
- AWS Lambda – Event-driven execution
- AWS Step Functions – Workflow orchestration
- Amazon SNS – Pipeline notifications
- GitHub – Source code and documentation management

## 3. Architecture

Source Data → Amazon S3 → AWS Glue Crawlers → PySpark ETL → Processed Data → Amazon Athena → Analytical Queries

Automation:

Amazon S3 Event → AWS Lambda → AWS Step Functions → AWS Glue → Amazon SNS

## 4. Data Processing

The project processes the following datasets:

- Sales
- Customers
- Products
- Product Updates
- Stores
- Suppliers
- Inventory Movements
- Customer Activity

The pipeline performs data validation, duplicate detection, invalid-record handling, cleaning and transformation.

## 5. Data Quality and Reconciliation

The sales cleaning process produced the following results:

| Metric | Records |
|---|---:|
| Source records | 300,500 |
| Accepted records | 299,596 |
| Quarantined records | 411 |
| Rejected duplicate records | 493 |

All source records are accounted for in the above categories.

## 6. Data Warehouse

The analytical warehouse includes:

- Fact Sales
- Customer Dimension
- Product Dimension
- Store Dimension
- Date Dimension
- Channel Dimension
- Payment Dimension

The product dimension implements Slowly Changing Dimension Type 2 (SCD Type 2) to maintain product history.

The final sales fact table is `fact_sales_final`, containing 299,596 records.

## 7. Automation

The pipeline uses event-driven automation:

1. A new JSON file is uploaded to the configured S3 trigger folder.
2. AWS Lambda receives the S3 event.
3. Lambda starts the Step Functions workflow.
4. Step Functions executes the AWS Glue ETL job.
5. Amazon SNS sends pipeline success or failure notifications.

## 8. Validation Results

- 299,596 cleaned sales records.
- 299,596 unique transactions in the cleaned sales output.
- 1,380 product dimension records, including historical versions.
- Successful AWS Glue execution.
- Successful Step Functions execution.
- SNS notifications working.

## 9. Project Limitations and Assumptions

- Amazon Athena is used for SQL-based warehouse operations. The challenge's Oracle SQL/PLSQL requirement has not been implemented.
- QuickSight dashboard implementation is currently pending.
- Schema variation and safe rerun behaviour require additional incident testing.
- AWS service usage may incur charges depending on execution and storage.

## 10. Repository Structure

- `docs/` – Project documentation and reports.
- `scripts/` – ETL, SQL and automation scripts.
- `screenshots/` – AWS implementation evidence.
- `sample_data/` – Sample-data documentation.

## 11. Team Contributions

Team members and their responsibilities will be documented in `docs/team_contributions.md`.

## 12. Conclusion

RetailX demonstrates an AWS-based retail data engineering pipeline integrating cloud storage, distributed data processing, analytical querying, data quality checks and event-driven automation.