# RetailPulse --- End-to-End E-Commerce Data Engineering Platform

> **Smarter Data. Better Decisions.**\
> A hands-on, end-to-end data engineering project that extracts
> e-commerce data from multiple relational databases, validates and
> transforms it with Python and PySpark, orchestrates the workflow with
> Apache Airflow, stores analytical data in Amazon S3, queries it with
> Amazon Athena, and presents business insights in Power BI.

------------------------------------------------------------------------

## Table of Contents

-   [Project Overview](#project-overview)
-   [What I Built](#what-i-built)
-   [Architecture](#architecture)
-   [Technology Stack](#technology-stack)
-   [Source Systems and Data Model](#source-systems-and-data-model)
-   [End-to-End Pipeline](#end-to-end-pipeline)
-   [Data Quality and Validation](#data-quality-and-validation)
-   [AWS Data Lake and Athena](#aws-data-lake-and-athena)
-   [Airflow Orchestration](#airflow-orchestration)
-   [Power BI Dashboard](#power-bi-dashboard)
-   [Project Structure](#project-structure)
-   [Implementation and Setup](#implementation-and-setup)
-   [Results and Validation](#results-and-validation)
-   [Security and Cost
    Considerations](#security-and-cost-considerations)
-   [Limitations and Future
    Improvements](#limitations-and-future-improvements)
-   [Author](#author)

------------------------------------------------------------------------

## Project Overview

RetailPulse simulates a small e-commerce analytics platform. The
operational data is distributed across **MySQL** and **PostgreSQL**
databases. The project brings these sources together into a curated
sales dataset and makes it available for analytics.

I built the workflow in stages:

1.  Created and populated relational source databases.
2.  Extracted data from MySQL and PostgreSQL using Python and
    SQLAlchemy.
3.  validated raw files and cleaned the extracted datasets.
4.  Joined the sales-related datasets into a line-item sales fact table.
5.  Validated the business calculations and data quality.
6.  Used PySpark to write partitioned Parquet output.
7.  Uploaded raw, processed, CSV and Parquet data to Amazon S3.
8.  Registered and queried CSV and Parquet tables in Amazon Athena.
9.  Orchestrated the end-to-end workflow with Apache Airflow running in
    Docker.
10. Connected Power BI to Athena and built a five-page interactive
    dashboard.
11. Prepared the project for version control and GitHub publication.

The current implementation uses a deliberately small sample dataset to
demonstrate the complete workflow. It is a learning and portfolio
project, not a production-scale platform.

## What I Built

-   **Two operational data sources:** MySQL and PostgreSQL.
-   **Python ETL modules:** extraction, cleaning, transformation,
    loading and validation.
-   **Curated sales fact:** combines order, customer, order-item and
    product information.
-   **PySpark transformation:** creates year/month-partitioned Parquet
    files.
-   **AWS data lake:** private S3 bucket with raw, processed, curated
    and Athena-results prefixes.
-   **Athena analytics:** external CSV and Parquet tables and SQL-based
    analysis.
-   **Airflow orchestration:** an eight-task DAG that coordinates
    extraction through S3 upload.
-   **Power BI report:** five pages covering executive, product,
    customer, operations and data-quality analysis.

## Architecture

``` mermaid
flowchart TD
    subgraph Sources["Operational Data Sources"]
        MYSQL["MySQL<br/>customers, orders, order_items"]
        POSTGRES["PostgreSQL<br/>suppliers, products, inventory"]
    end

    subgraph ETL["Python ETL"]
        EXTRACT["Extract with SQLAlchemy"]
        RAW["Raw CSV files"]
        VALIDATE["Raw data validation"]
        CLEAN["Data cleaning"]
        TRANSFORM["Sales fact transformation"]
        FACT["Curated sales_fact.csv"]
        FACTCHECK["Sales fact validation"]
    end

    subgraph SPARK["Distributed Data Processing"]
        SPARKJOB["PySpark transformation"]
        PARQUET["Year/month partitioned Parquet"]
    end

    subgraph CLOUD["AWS Analytics Layer"]
        S3["Amazon S3 data lake"]
        ATHENA["Amazon Athena"]
    end

    subgraph BI["Business Intelligence"]
        POWERBI["Power BI dashboard"]
    end

    AIRFLOW["Apache Airflow<br/>Docker orchestration"]

    MYSQL --> EXTRACT
    POSTGRES --> EXTRACT
    EXTRACT --> RAW
    RAW --> VALIDATE
    VALIDATE --> CLEAN
    CLEAN --> TRANSFORM
    TRANSFORM --> FACT
    FACT --> FACTCHECK
    FACTCHECK --> SPARKJOB
    SPARKJOB --> PARQUET
    RAW --> S3
    CLEAN --> S3
    FACT --> S3
    PARQUET --> S3
    S3 --> ATHENA
    ATHENA --> POWERBI

    AIRFLOW -. orchestrates .-> EXTRACT
    AIRFLOW -. orchestrates .-> VALIDATE
    AIRFLOW -. orchestrates .-> CLEAN
    AIRFLOW -. orchestrates .-> TRANSFORM
    AIRFLOW -. orchestrates .-> FACTCHECK
    AIRFLOW -. triggers .-> SPARKJOB
    AIRFLOW -. orchestrates .-> S3
```

### Orchestration and Spark integration

Airflow runs in a Docker container. A separate Spark Docker service
exposes an internal HTTP endpoint used by the Airflow DAG to trigger the
fixed PySpark transformation script. The Spark service invokes
`spark-submit`; the Airflow task checks the response and fails if the
Spark job does not succeed. The service port is intended for the
internal Docker network and is not published to the host.

## Technology Stack

  Area                      Tools
  ------------------------- -------------------------------------------
  Programming               Python
  Relational databases      MySQL, PostgreSQL
  Database access           SQLAlchemy, PyMySQL, psycopg2
  Data manipulation         Pandas, NumPy
  Big data processing       Apache PySpark
  Storage formats           CSV, Parquet
  Cloud object storage      Amazon S3
  SQL analytics             Amazon Athena
  Metadata catalog          AWS Glue Data Catalog
  Workflow orchestration    Apache Airflow 3
  Containerization          Docker, Docker Compose
  Business intelligence     Power BI Desktop
  Cloud SDK                 Boto3
  Version control           Git, GitHub
  Development environment   Windows, PowerShell, WSL2 Ubuntu, VS Code

## Source Systems and Data Model

The project uses two local relational databases.

### MySQL --- `retailpulse_mysql`

  Table           Purpose                                   Sample rows
  --------------- --------------------------------------- -------------
  `customers`     Customer details                                    5
  `orders`        Order headers and transaction details               5
  `order_items`   Individual products within each order               7

### PostgreSQL --- `postgres`

  Table         Purpose                              Sample rows
  ------------- ---------------------------------- -------------
  `suppliers`   Supplier information                           3
  `products`    Product catalogue and categories               5
  `inventory`   Product inventory information                  5

The product identifiers in the two databases are logical references.
They are not enforced as cross-database foreign keys.

## End-to-End Pipeline

### 1. Database setup

Created the MySQL and PostgreSQL databases and populated the six source
tables with sample e-commerce data. Stored connection settings in a
local `.env` file and loaded them through `python-dotenv`.

Database connection code uses SQLAlchemy URL construction rather than
manually concatenating credentials into connection strings.

### 2. Data extraction

Implemented separate extraction modules:

-   `src/extract/extract_mysql.py`
-   `src/extract/extract_postgres.py`

The modules connect to their respective databases, extract the source
tables and write CSV files into `data/raw/`. Extraction errors are
raised so that the orchestration task can report failures rather than
silently continuing.

### 3. Raw data validation

Implemented `src/validation/validate_raw_data.py`.

The raw validation checks:

-   Expected source files are available.
-   CSV files can be read.
-   Actual row counts can be compared with expected counts.
-   Missing values and exact duplicate rows are reported.

For the sample data, six datasets contained 30 records in total, with no
missing values and no exact duplicate rows.

### 4. Data cleaning

Implemented `src/transform/clean_data.py`.

The cleaning process:

-   Standardizes column names.
-   Removes exact duplicate rows.
-   Parses date-like columns.
-   Writes cleaned datasets to `data/processed/`.
-   Collects dataset-level failures and raises an error if a dataset
    cannot be processed.

### 5. Sales fact transformation

Implemented `src/transform/transform_sales.py`.

The transformation combines:

-   Orders with customers using `customer_id`.
-   Orders with order items using `order_id`.
-   Order items with products using `product_id`.

It calculates:

``` text
line_total = quantity * transaction_unit_price
```

The resulting `sales_fact.csv` contains 18 columns, including order,
customer, product, quantity, price and revenue fields.

The product catalogue price is retained separately from the transaction
unit price to avoid confusing the two values.

### 6. Sales fact validation

Implemented `src/validation/validate_sales_fact.py`.

The validation checks:

-   Required columns are present.
-   Expected record count is met.
-   `order_item_id` is unique.
-   Required fields do not contain nulls.
-   `line_total` matches quantity multiplied by transaction unit price.
-   Repeated order totals are consistent within each order.

The sample sales fact passed these checks.

### 7. PySpark transformation

Implemented `src/transform/transform_sales_spark.py`.

The Spark job:

-   Reads the curated sales CSV.
-   Converts `order_date` to a date type.
-   Derives `order_year` and `order_month`.
-   Writes Parquet output partitioned by year and month.
-   Reads the Parquet output again to verify the record count.

The resulting partition structure is similar to:

``` text
data/curated/parquet/sales_fact/
└── order_year=2026/
    └── order_month=11/
        └── part-....snappy.parquet
```

Also implemented `src/validation/validate_parquet.py` to verify the
Parquet record count, required columns, null values, duplicate
order-item identifiers, revenue total and partition values.

### 8. Upload to Amazon S3

Implemented `src/load/upload_to_s3.py` using Boto3.

The project uploads:

-   Raw MySQL CSV files.
-   Raw PostgreSQL CSV files.
-   Processed CSV files.
-   Curated sales fact CSV.
-   Partitioned Parquet output.

The upload module also checks the Parquet objects and removes obsolete
Parquet files from the target sales-fact prefix after successful
uploads, preventing old output files from accumulating when the Spark
job rewrites the dataset.

The S3 bucket is private and uses server-side encryption with Amazon
S3-managed keys (SSE-S3).

### 9. Amazon Athena

Created the `retailpulse` Athena database and external tables over the
S3 data.

Implemented and tested:

-   CSV external table: `retailpulse.sales_fact`
-   Parquet external table: `retailpulse.sales_fact_parquet`
-   Year/month partition discovery using `MSCK REPAIR TABLE`.
-   Aggregations by category and product.
-   Order-level revenue and average order value queries.
-   CSV versus Parquet record-count and revenue comparisons.

**Important metric rule:** `order_total` is repeated on every line item
belonging to an order. Therefore, summing `order_total` directly at
line-item grain overstates revenue. For total sales, use
`SUM(line_total)`. For average order value, first aggregate to one total
per `order_id`, then average those order totals.

### 10. Apache Airflow orchestration

Created `airflow/dags/retailpulse_etl_pipeline.py`.

The DAG contains eight tasks:

1.  `extract_mysql`
2.  `extract_postgres`
3.  `validate_raw_data`
4.  `clean_data`
5.  `transform_sales`
6.  `validate_sales_fact`
7.  `run_spark_transformation`
8.  `upload_to_s3`

The MySQL and PostgreSQL extraction tasks run in parallel. The remaining
tasks execute in dependency order.

Airflow runs in Docker using `LocalExecutor`. The Spark service runs
separately in Docker and is triggered by the DAG over the internal
Docker network.

A complete manual DAG run was verified with all eight tasks in the
`success` state. The resulting Parquet file was checked in S3, and the
Athena table was queried again to confirm the final record count and
revenue.

### 11. Power BI dashboard

Connected Power BI Desktop to Amazon Athena through the Amazon Athena
ODBC driver and loaded `sales_fact_parquet`.

Created DAX measures for revenue, orders, units sold, average order
value, average selling price and customer metrics.

The report contains five pages:

  -----------------------------------------------------------------------
  Page                                Contents
  ----------------------------------- -----------------------------------
  Executive Overview                  Revenue, orders, units, average
                                      order value, category revenue,
                                      monthly trend, top products and
                                      payment methods

  Product & Sales Analysis            Product/category revenue, order
                                      status, city sales, units sold,
                                      category/payment matrix and slicers

  Customer Analysis                   Customer revenue, top customers,
                                      orders by city, order frequency,
                                      average revenue per customer and
                                      customer details

  Order & Operations Analysis         Orders by status, revenue and
                                      orders by payment method, order
                                      values, daily order trend and order
                                      details

  Data Quality & Pipeline Monitoring  Processed record count, duplicate
                                      and missing-value indicators,
                                      records by dataset, Airflow task
                                      status and successful task count
  -----------------------------------------------------------------------

The report also includes a consistent RetailPulse background, page
navigation and interactive slicers.

Some data-quality and Airflow monitoring cards/tables in this
demonstration are **static snapshots of the verified sample run**, not
live monitoring connections. They should be connected to persisted
pipeline audit data before being described as real-time monitoring.

## Project Structure

``` text
RetailPulse/
├── airflow/
│   └── dags/
│       └── retailpulse_etl_pipeline.py
├── config/
├── data/
│   ├── raw/                 # Local generated data; excluded from Git
│   ├── processed/           # Local generated data; excluded from Git
│   └── curated/             # Local generated data; excluded from Git
├── docs/
├── scripts/
│   └── spark_service.py
├── sql/
│   ├── mysql/
│   ├── postgresql/
│   └── analytics/
├── src/
│   ├── database/
│   │   └── connections.py
│   ├── extract/
│   │   ├── extract_mysql.py
│   │   └── extract_postgres.py
│   ├── load/
│   │   └── upload_to_s3.py
│   ├── transform/
│   │   ├── clean_data.py
│   │   ├── transform_sales.py
│   │   └── transform_sales_spark.py
│   ├── utils/
│   └── validation/
│       ├── validate_raw_data.py
│       ├── validate_sales_fact.py
│       └── validate_parquet.py
├── tests/
├── .env.example
├── .gitignore
├── docker-compose.yaml
├── requirements.txt
└── README.md
```

The exact repository contents may evolve as documentation, tests and SQL
scripts are added. Local datasets, credentials, Airflow logs and Power
BI `.pbix` files are intentionally excluded from version control.

## Implementation and Setup

These instructions describe how another developer can configure their
own environment. The AWS account, bucket, database credentials, IAM
permissions and local database data must be supplied by the developer.

### Prerequisites

-   Git
-   Python compatible with the pinned project dependencies
-   Java 17 for the local PySpark setup
-   MySQL and PostgreSQL
-   Docker Desktop with Docker Compose
-   AWS account and AWS CLI
-   An S3 bucket in the selected AWS region
-   IAM permissions for the required S3 and Athena operations
-   Power BI Desktop (optional, for the dashboard)

### 1. Clone the repository

``` bash
git clone https://github.com/<YOUR_GITHUB_USERNAME>/RetailPulse.git
cd RetailPulse
```

### 2. Create and activate a Python environment

Windows PowerShell:

``` powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

### 3. Install Python dependencies

``` powershell
python -m pip install --upgrade pip
pip install -r requirements.txt
```

### 4. Configure database environment variables

Copy the template:

``` powershell
Copy-Item .env.example .env
```

Edit `.env` with the connection details for your own MySQL and
PostgreSQL databases. Create the required databases and tables using the
SQL scripts supplied in the repository, if present.

Do not commit `.env`.

### 5. Configure AWS

Configure an AWS CLI profile on your own machine. Set the profile name
through the `AWS_PROFILE` environment variable if it is not `default`.

The Docker Compose configuration uses the AWS credentials file mounted
read-only into the Airflow container. Do not place AWS keys directly in
the Compose file, DAG, Python source or README.

Create your own private S3 bucket and update the bucket configuration
used by the upload script and Athena table definitions. Review AWS
service pricing and configure a billing budget before enabling paid
resources.

The original demonstration was deployed in AWS region `ap-southeast-2`
(Sydney). Change the region consistently if deploying elsewhere.

### 6. Start the Docker services

``` powershell
docker compose config --quiet
docker compose up -d
docker compose ps
```

The Compose file starts Airflow and the Spark service. Confirm that both
containers are healthy/running before triggering the DAG.

### 7. Access Airflow

Open:

``` text
http://localhost:8080
```

Use the Airflow credentials generated by your local Airflow
installation. Enable and trigger `retailpulse_etl_pipeline` from the
Airflow UI.

### 8. Verify the output

After a successful DAG run:

-   Check local raw, processed and curated output folders.
-   Check the S3 raw, processed and curated prefixes.
-   Confirm that partitioned Parquet files exist in the expected S3
    prefix.
-   Query the Athena CSV and Parquet tables.
-   Compare record counts and revenue totals.

### 9. Power BI

Install the official Amazon Athena ODBC driver, configure a DSN for your
own AWS region, S3 query-results location, database and workgroup, and
connect Power BI to the Parquet table.

The `.pbix` report is a local binary artifact and is excluded from Git
by the project `.gitignore`. Add dashboard screenshots to a
documentation or image folder if you want to display the report in this
repository.

## Results and Validation

The completed sample run produced the following results:

  Validation / Metric                                Result
  --------------------------------------------- -----------
  Source datasets                                         6
  Total raw records extracted                            30
  Raw missing values                                      0
  Raw exact duplicate rows                                0
  Curated sales fact records                              7
  Curated sales fact columns                             18
  Parquet records                                         7
  Parquet data columns plus partition columns            20
  Distinct orders                                         5
  Total line-item revenue                         15,791.00
  Average order value                              3,158.20
  Airflow tasks successful in verified run           8 of 8

The sample order totals were:

    Order ID   Order total
  ---------- -------------
           1         3,298
           2         2,598
           3         5,499
           4         1,999
           5         2,397

The values above are from the small demonstration dataset and are not
benchmarks of throughput, scalability or production reliability.

## Security and Cost Considerations

-   `.env`, local AWS credentials, private keys and generated datasets
    must remain out of Git.
-   Use IAM roles or profiles and least-privilege policies where
    possible.
-   Keep the S3 bucket private and enable encryption.
-   Do not expose the internal Spark service port publicly.
-   The sample Airflow-to-Spark HTTP service is a demonstration
    integration, not a production-authenticated job API.
-   Monitor AWS usage and configure a budget. AWS credits do not
    guarantee that every service or operation is free.
-   The project uses S3 and Athena for the cloud analytics layer; it
    does not require Amazon Redshift.

## Limitations and Future Improvements

The current implementation is a working end-to-end demonstration built
with a small sample dataset. The following are planned improvements, not
features claimed as completed:

-   Add larger and continuously changing e-commerce datasets.
-   Implement incremental extraction and change data capture (CDC).
-   Add automated unit and integration tests for every transformation.
-   Persist pipeline run metadata and data-quality metrics for genuinely
    dynamic Power BI monitoring.
-   Add structured logging, alerting, retries and failure notifications.
-   Add schema evolution handling and more robust data contracts.
-   Add CI/CD with GitHub Actions.
-   Manage AWS infrastructure with infrastructure as code.
-   Add production-grade authentication and authorization to internal
    services.
-   Add cost and performance monitoring for cloud workloads.

## Author

**`<YOUR NAME>`{=html}**\
Aspiring Data Engineer

**Skills demonstrated:** Python · SQL · MySQL · PostgreSQL · Pandas ·
PySpark · AWS S3 · Amazon Athena · Apache Airflow · Docker · Power BI ·
Git

-   GitHub: `https://github.com/nithya9097

------------------------------------------------------------------------

*RetailPulse --- Smarter Data. Better Decisions.*
