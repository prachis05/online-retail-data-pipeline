# Online Retail II — AWS Data Engineering Pipeline

## Overview

An end-to-end data engineering project built using AWS services and PySpark to process the Online Retail II dataset. The pipeline transforms raw transactional data into a cleaned dataset and a dimensional Gold layer designed for analytical SQL queries.

## Architecture

**Data flow:**

Raw CSV → Amazon S3 → AWS Glue (PySpark Cleaning) → Clean Parquet → AWS Glue (Gold Transformation) → Gold Parquet → Glue Data Catalog → Amazon Athena

### Data lake layers

- **Raw Layer:** Stores the original source dataset in Amazon S3.
- **Clean Layer:** Validates, cleans, deduplicates and transforms transactional data.
- **Gold Layer:** Stores analytics-ready fact and dimension tables in Parquet format.

## Technology Stack

- Amazon S3
- AWS Glue
- PySpark
- AWS Glue Data Catalog
- Amazon Athena
- SQL
- Parquet

## Data Processing

### Cleaning and validation

The cleaning pipeline performs:

- Data type conversion and validation
- Missing and invalid value handling
- Transaction validation
- Cancellation identification
- Duplicate removal
- Revenue calculation
- Rejected-record handling with rejection reasons
- Data quality checks and reconciliation

### Gold Layer

The Gold layer uses a dimensional model consisting of:

- `fact_sales`
- `dim_date`
- `dim_product`
- `dim_customer`
- `dim_country`

The fact table is partitioned by invoice year and month to support partition-aware analytical queries.

## Data Quality

The pipeline includes validation and reconciliation checks, including:

- Invalid record identification
- Rejected-record tracking
- Deduplication
- Revenue validation
- Fact table row-count validation
- Dimension key checks

## Analytical Queries

Queries implemented using Amazon Athena:

- Monthly revenue analysis
- Top products by revenue using ranking
- Revenue by country using fact-to-dimension joins

The SQL queries are available in `sql/analytics_queries.sql`.

## Repository Structure

```text
online-retail-data-pipeline/
├── jobs/
│   ├── retail_clean_job.py
│   └── retail_gold_job.py
├── sql/
│   └── analytics_queries.sql
└── README.md
```

## Dataset

Online Retail II dataset containing historical retail transaction data.

The dataset is not included in this repository.

## Future Improvements

- Workflow orchestration using AWS Step Functions
- Automated pipeline triggering
- CI/CD integration
- Additional data quality monitoring
- Expanded analytics and reporting

## Disclaimer

This project was developed as a learning and portfolio project using AWS cloud services.
