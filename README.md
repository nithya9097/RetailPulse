# RetailPulse --- End-to-End E-Commerce Data Engineering Platform

> **Smarter Data. Better Decisions.**\
> An end-to-end data engineering portfolio project built using the
> Brazilian Olist e-commerce dataset. The platform extracts data from
> MySQL and PostgreSQL, validates and transforms it using Python and
> PySpark, orchestrates the workflow with Apache Airflow, and stores
> analytical data in Amazon S3.

------------------------------------------------------------------------

## Table of Contents

-   [Project Overview](#project-overview)
-   [What I Built](#what-i-built)
-   [Architecture](#architecture)
-   [Technology Stack](#technology-stack)
-   [Source Systems and Data Model](#source-systems-and-data-model)
-   [End-to-End Pipeline](#end-to-end-pipeline)
-   [Project Structure](#project-structure)
-   [Implementation and Setup](#implementation-and-setup)
-   [Results and Validation](#results-and-validation)
-   [Security and Cost
    Considerations](#security-and-cost-considerations)
-   [Limitations and Future
    Improvements](#limitations-and-future-improvements)
-   [Dataset Attribution](#dataset-attribution)
-   [Author](#author)

------------------------------------------------------------------------

## Project Overview

RetailPulse is an end-to-end e-commerce data engineering project built
using the Brazilian Olist e-commerce dataset.

The project demonstrates how data distributed across multiple relational
databases can be extracted, validated, cleaned, transformed, and stored
in a cloud data lake for analytical use.

The source data is organized across two local relational databases:

-   **MySQL:** Customers, orders, order items, payments, and reviews.
-   **PostgreSQL:** Products, sellers, cleaned geolocation data, and
    product-category translations.

The pipeline combines these datasets into a curated sales fact table at
the **order-item grain**: each row represents one product item within an
order.

Python and SQLAlchemy handle extraction and database access, Pandas
supports data preparation and transformation, PySpark generates
partitioned Parquet output, Apache Airflow orchestrates the workflow,
and Amazon S3 stores the pipeline outputs.

The source dataset covers historical activity from 2016--2018. This is a
learning and portfolio project, not a production-scale platform.

## What I Built

-   **Multi-database ingestion:** Extracted nine datasets from MySQL and
    PostgreSQL.
-   **Python ETL pipeline:** Implemented extraction, cleaning,
    transformation, loading, and validation modules.
-   **Data quality checks:** Validated source files, curated records,
    duplicate order-item keys, required fields, and revenue
    calculations.
-   **Curated sales fact:** Created a 112,650-row, 32-column analytical
    dataset at order-item grain.
-   **PySpark processing:** Generated year/month-partitioned Parquet
    output across 24 year/month partitions.
-   **AWS data lake:** Uploaded raw, processed, curated CSV, and Parquet
    data to a private Amazon S3 bucket.
-   **Airflow orchestration:** Built an eight-task DAG to coordinate
    extraction through cloud upload.
-   **S3 upload verification:** Uploaded 28 CSV files and 45 Parquet
    files; verified all 45 Parquet objects.
-   **Portfolio documentation:** Documented the architecture,
    implementation, validation results, and deployment considerations.

**Dashboard status:** The existing Power BI report is still connected to
the original RetailPulse sample dataset. Migration of the dashboard to
the Olist dataset is a planned improvement, not a completed feature.

## Architecture

The pipeline uses two relational databases as source systems and
processes Olist data through Python, PySpark, and Apache Airflow before
storing the outputs in Amazon S3.

``` mermaid
flowchart TD
    subgraph Sources["Olist Source Data"]
        MYSQL["MySQL<br/>Customers, Orders, Order Items<br/>Payments, Reviews"]
        POSTGRES["PostgreSQL<br/>Products, Sellers<br/>Geolocation, Category Translation"]
    end

    subgraph ETL["Python ETL Pipeline"]
        EXTRACT["Data Extraction"]
        RAW["Raw CSV Files"]
        VALIDATE["Raw Data Validation"]
        CLEAN["Data Cleaning"]
        TRANSFORM["Sales Fact Transformation"]
        FACT["Curated Sales Fact<br/>112,650 Rows"]
        FACTCHECK["Sales Fact Validation"]
    end

    subgraph SPARK["Data Processing"]
        SPARKJOB["PySpark Transformation"]
        PARQUET["Partitioned Parquet<br/>24 Year/Month Partitions"]
    end

    subgraph CLOUD["AWS Data Lake"]
        S3["Amazon S3<br/>Raw / Processed / Curated"]
        GLUE["AWS Glue Data Catalog"]
        ATHENA["Amazon Athena<br/>Latest-run catalog integration pending"]
    end

    AIRFLOW["Apache Airflow<br/>Docker Orchestration"]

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

    S3 -.-> GLUE
    GLUE -.-> ATHENA

    AIRFLOW -. orchestrates .-> EXTRACT
    AIRFLOW -. orchestrates .-> VALIDATE
    AIRFLOW -. orchestrates .-> CLEAN
    AIRFLOW -. orchestrates .-> TRANSFORM
    AIRFLOW -. triggers .-> SPARKJOB
    AIRFLOW -. orchestrates .-> S3
```

### Orchestration and Spark integration

Apache Airflow runs in Docker using `LocalExecutor`. A separate Spark
Docker service exposes an internal HTTP endpoint that the Airflow DAG
uses to trigger the PySpark transformation.

The Spark service invokes `spark-submit`. The Airflow task checks the
service response and fails if the Spark job does not complete
successfully.

The DAG is manually triggered (`schedule=None`) and contains eight
tasks. The MySQL and PostgreSQL extraction tasks can run in parallel;
downstream validation and transformation tasks follow the defined
dependencies.

### Cloud catalog and analytics status

The Olist Parquet output is uploaded to timestamped S3 run directories.
An AWS Glue Olist table already exists, but its current S3 location
points to an older Parquet prefix rather than the latest timestamped
run.

Consequently, the latest Olist run is not yet represented by a Glue
table whose location has been updated to that run. Do not use the
existing table to validate the latest run until the catalog location and
partition metadata are corrected. Athena integration with the latest
timestamped output remains a future improvement.

### Power BI status

The existing Power BI dashboard remains connected to the original sample
dataset. Connecting a new dashboard to the Olist output is planned.

## Technology Stack

  -----------------------------------------------------------------------
  Area                                Tools
  ----------------------------------- -----------------------------------
  Programming                         Python

  Relational databases                MySQL, PostgreSQL

  Database access                     SQLAlchemy, PyMySQL, psycopg2

  Data manipulation                   Pandas, NumPy

  Big data processing                 Apache PySpark

  Storage formats                     CSV, Parquet

  Cloud object storage                Amazon S3

  Metadata catalog                    AWS Glue Data Catalog

  SQL analytics                       Amazon Athena (earlier
                                      catalog/query validation;
                                      latest-run integration pending)

  Workflow orchestration              Apache Airflow 3

  Containerization                    Docker, Docker Compose

  Cloud SDK                           Boto3

  Business intelligence               Power BI Desktop (legacy sample
                                      dashboard)

  Version control                     Git, GitHub

  Development environment             Windows, PowerShell, WSL2, VS Code
  -----------------------------------------------------------------------

## Source Systems and Data Model

The Olist source data is split across two local relational databases.

### MySQL --- `retailpulse_olist_mysql`

  -----------------------------------------------------------------------
  Table                               Purpose
  ----------------------------------- -----------------------------------
  `customers`                         Customer identifiers and customer
                                      location attributes

  `orders`                            Order status and purchase,
                                      approval, carrier, and delivery
                                      timestamps

  `order_items`                       Products, sellers, item prices,
                                      freight values, and order-item
                                      identifiers

  `payments`                          Payment type, installment count,
                                      and payment value

  `reviews`                           Customer review scores, comments,
                                      and review timestamps
  -----------------------------------------------------------------------

### PostgreSQL --- `retailpulse_olist_postgres`

  -------------------------------------------------------------------------
  Table                                 Purpose
  ------------------------------------- -----------------------------------
  `products`                            Product attributes, dimensions,
                                        weight, and category

  `sellers`                             Seller identifiers and seller
                                        location attributes

  `geolocation_clean`                   Deduplicated ZIP-prefix geolocation
                                        records

  `product_category_name_translation`   Portuguese-to-English
                                        product-category mappings
  -------------------------------------------------------------------------

The databases are joined through logical business identifiers.
Cross-database relationships are created during transformation; they are
not enforced as database-level foreign keys.

### Curated sales fact

The curated dataset is stored locally as `data/curated/sales_fact.csv`
before Spark processing.

-   **Grain:** One record per `(order_id, order_item_id)`.
-   **Rows:** 112,650.
-   **Columns:** 32.
-   **Duplicate order-item keys:** 0.
-   **Source coverage:** Historical Olist data from 2016--2018.

Important revenue definitions:

  -----------------------------------------------------------------------
  Metric                              Meaning
  ----------------------------------- -----------------------------------
  `price`                             Item/line revenue recorded in the
                                      Olist order-items dataset

  `freight_value`                     Freight charge associated with the
                                      order item

  Item revenue                        Sum of `price`

  Freight revenue                     Sum of `freight_value`

  Revenue including freight           Sum of `price + freight_value`
  -----------------------------------------------------------------------

The Olist order-items dataset does not provide a separate item quantity
field. Therefore, the pipeline does **not** invent a
`quantity × unit_price` calculation. The `price` field is treated as the
line-item price/revenue value, and freight is kept separate.

Payment records are not directly joined at line-item grain without
aggregation, because an order can have multiple payment records. Doing
so without controlling the join grain could multiply item revenue.

## End-to-End Pipeline

### 1. Database setup

Created separate MySQL and PostgreSQL databases for the Olist source
tables. Database connection settings are supplied through environment
variables and loaded locally using `python-dotenv`.

Database connection code uses SQLAlchemy URL construction rather than
manually concatenating credentials into connection strings.

The original sample databases (`retailpulse_mysql` and
`retailpulse_postgres`) are separate from the Olist databases and should
be preserved as the original demo implementation.

### 2. Data extraction

Implemented separate extraction modules:

-   `src/extract/extract_mysql.py`
-   `src/extract/extract_postgres.py`

The MySQL extraction module reads customers, orders, order items,
payments, and reviews. The PostgreSQL extraction module reads products,
sellers, cleaned geolocation data, and category translations.

The modules write extracted CSV files into `data/raw/`. Extraction
errors are raised so the orchestration task can report failures rather
than silently continuing.

The completed extraction workflow covers nine datasets. The project
validation notes report 1,289,093 extracted records across the nine
loaded datasets. The original source-file row counts and the
post-cleaning/extraction counts differ because geolocation duplicates
are removed during preparation.

### 3. Raw data validation

Implemented `src/validation/validate_raw_data.py`.

The validation process checks:

-   Expected source files are available.
-   CSV files can be read.
-   Actual row counts can be compared with expected counts.
-   Missing values and exact duplicate rows are reported.
-   Dataset-level validation failures are surfaced to the pipeline.

### 4. Data cleaning

Implemented `src/transform/clean_data.py`.

The cleaning process:

-   Standardizes column names.
-   Removes exact duplicate rows where appropriate.
-   Parses date-like columns.
-   Preserves meaningful missing values rather than replacing every
    null.
-   Writes cleaned datasets to `data/processed/`.
-   Collects dataset-level failures and raises an error if a dataset
    cannot be processed.

Examples of intentional missing values include delivery timestamps for
orders that were canceled or unavailable, optional review comments, and
unavailable product attributes.

Geolocation exact duplicates were removed. Product category gaps are
represented as an unknown category where needed for the curated output.

### 5. Sales fact transformation

Implemented `src/transform/transform_sales.py`.

The transformation combines order, customer, order-item, product,
seller, and other relevant attributes to create a denormalized
analytical dataset at order-item grain.

The resulting `sales_fact.csv` contains 112,650 records and 32 columns.

Revenue is calculated using the Olist source semantics:

``` text
item_revenue = price
revenue_including_freight = price + freight_value
```

The pipeline keeps item price and freight as separate measures. It does
not multiply price by a fabricated quantity field.

Payment data is handled carefully to avoid multiplying order-item
revenue when an order has multiple payment rows.

### 6. Sales fact validation

Implemented `src/validation/validate_sales_fact.py`.

The validation checks include:

-   Required columns are present.
-   Expected record count is met.
-   The composite key `(order_id, order_item_id)` is unique.
-   Required fields do not contain unexpected nulls.
-   Revenue and freight totals reconcile with the source data.
-   Relationships to product and seller records are checked.
-   Data quality exceptions are reported.

The completed curated dataset contains 112,650 rows with zero duplicate
order-item keys.

### 7. PySpark transformation

Implemented `src/transform/transform_sales_spark.py`.

The Spark job:

-   Reads the curated sales CSV.
-   Converts date/time columns to appropriate Spark types.
-   Derives `order_year` and `order_month`.
-   Preserves ZIP-code prefixes as five-character strings, including
    leading zeroes.
-   Writes Parquet output partitioned by year and month.
-   Reads the Parquet output again for validation.

The generated output contains 24 year/month partitions across the source
dataset's 2016--2018 date range.

The output is written under a run-specific local directory and then
uploaded to a timestamped S3 prefix.

Also implemented `src/validation/validate_parquet.py` to verify record
count, columns, required nulls, duplicate order-item keys, revenue
totals, and partition values.

The completed Parquet validation reported:

-   112,650 input records.
-   112,650 output records.
-   32 data columns.
-   Zero nulls in the required-field checks.
-   Zero duplicate composite order-item keys.
-   24 year/month partitions.
-   All 12 validation checks passed.

### 8. Upload to Amazon S3

Implemented `src/load/upload_to_s3.py` using Boto3.

The upload process includes:

-   Raw MySQL CSV files.
-   Raw PostgreSQL CSV files.
-   Processed CSV files.
-   Curated sales fact CSV.
-   Partitioned Parquet output.

Parquet output is uploaded to a timestamped run prefix, following a
structure similar to:

``` text
s3://<your-bucket>/curated/parquet/olist_sales_fact_runs/
    run_<timestamp>/
        order_year=2016/
        order_year=2017/
        order_year=2018/
```

The uploader verifies the uploaded objects. It does not delete previous
run folders; each run is retained under its own prefix.

Verified upload results for the completed run:

-   28 CSV files uploaded.
-   45 Parquet files uploaded.
-   45 Parquet files verified in S3.
-   Total Parquet object size: 22,679,925 bytes.
-   Failed uploads: 0.

The S3 bucket is intended to remain private and uses server-side
encryption. Configure encryption and bucket access controls in your own
AWS environment.

### 9. AWS Glue and Amazon Athena

An Olist Glue database and Parquet table were created during the
project. Earlier Athena queries were used to validate the registered
dataset, including record counts and revenue totals.

There is an important catalog limitation in the current implementation:
the existing Glue table points to an older Parquet prefix, while the
latest successful Airflow run writes to a timestamped run prefix.

The current AWS account's organization-level service control policy
prevents the required Glue table update operation. Therefore:

-   The latest timestamped S3 run has been independently verified.
-   The existing Glue table has not been redirected to the latest run.
-   The existing table should not be used to claim that the latest run
    has been queried successfully.
-   Updating the Glue location/partitions and validating the latest run
    through Athena remain pending.

Do not point a Glue table at a prefix containing multiple copies of the
same dataset unless the table design explicitly handles that layout;
otherwise, query results can double-count records.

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
`success` state. The run also completed the S3 upload and object
verification.


### 11. Power BI Dashboard

An interactive Power BI dashboard was developed using the curated Olist sales fact dataset containing 112,650 order-item records.

The dashboard provides insights into Brazilian e-commerce performance, customer behavior, product sales, and delivery operations.

**Dashboard screenshots:**

#### Page 1 – E-Commerce Executive Overview

![Executive Overview](docs/dashboard-screenshots/Olist_RetailPulse_Page1_ExecutiveOverview.png)

#### Page 2 – Customer & Product Analysis

![Customer and Product Analysis](docs/dashboard-screenshots/Olist_RetailPulse_Page2_CustomerProduct.png)

#### Page 3 – Delivery & Operations Analysis

![Delivery and Operations Analysis](docs/dashboard-screenshots/Olist_RetailPulse_Page3_DeliveryOperations.png)

#### Page 4 – About & Data Information

![About and Data Information](docs/dashboard-screenshots/Olist_RetailPulse_Page4_AboutProject.png)

**Dashboard features:**
- Revenue, freight, orders, customers, products, and sellers KPIs.
- Monthly revenue and delivery performance trends.
- Top products, sellers, and customers by revenue.
- Customer distribution by Brazilian state.
- Order status and delivery delay analysis.
- Interactive year, customer state, and order status slicers.

**Download the complete dashboard report:** [RetailPulse Olist Dashboard (PDF)](docs/dashboard-screenshots/RetailPulse_Olist.pdf)

**Tools:** Power BI | DAX | Power Query

The Power BI `.pbix` file is maintained locally and excluded from Git.


## Project Structure

The repository contains the ETL modules, Airflow DAG, Spark service,
configuration, and supporting scripts. The exact contents may evolve as
the project develops.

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
│   │   ├── load_olist_mysql.py
│   │   ├── load_olist_postgres.py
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

Local datasets, credentials, Airflow logs, generated Parquet files, and
Power BI `.pbix` files are intentionally excluded from version control.

## Implementation and Setup

These instructions describe how another developer can configure their
own environment. Database data, credentials, AWS resources, IAM
permissions, and local configuration must be supplied by the developer.

### Prerequisites

-   Git
-   Python version compatible with the project's pinned dependencies
-   Java version required by the Spark Docker image or local Spark
    tooling
-   MySQL and PostgreSQL, or the database services/configuration used by
    the project
-   Docker Desktop with Docker Compose
-   AWS account and AWS CLI
-   A private S3 bucket in the selected AWS region
-   IAM permissions for the S3 operations required by the upload script
-   Power BI Desktop (optional; the current report is a legacy sample
    report)

### 1. Clone the repository

``` powershell
git clone https://github.com/nithya9097/RetailPulse.git
cd RetailPulse
```

If the Olist migration is maintained on a separate branch, check out the
appropriate branch:

``` powershell
git checkout feature/olist-dataset-migration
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

Edit `.env` with connection details for your own MySQL and PostgreSQL
databases. Create the required Olist databases and tables, then load the
source data using the project's database loading scripts where
applicable.

Do not commit `.env`. Never paste passwords, database URLs, access
tokens, or AWS credentials into source control.

### 5. Configure AWS

Configure AWS CLI authentication on your own machine. Use an AWS profile
or another supported credential mechanism rather than hardcoding
credentials.

Update the bucket name and region in the project configuration to match
your own AWS environment. The original development environment used the
`ap-southeast-2` region.

The Docker Compose configuration must provide the Airflow container with
the AWS identity/credentials required by Boto3. Do not put AWS keys
directly in the Compose file, DAG, Python source, or README.

The upload script requires permission to write and verify the relevant
S3 objects. Review bucket policies, IAM permissions, encryption
settings, and AWS service pricing before running the pipeline.

### 6. Start the Docker services

Review the Docker Compose configuration and then run:

``` powershell
docker compose config --quiet
docker compose up -d
docker compose ps
```

Confirm that the Airflow and Spark services are running before
triggering the DAG.

### 7. Access Airflow

Open:

``` text
http://localhost:8080
```

Use the Airflow credentials configured for your local installation.
Confirm that `retailpulse_etl_pipeline` is available, then trigger a
manual run.

### 8. Verify the output

After a successful DAG run:

-   Check local raw, processed, and curated output folders.
-   Review the Airflow task states and task logs.
-   Confirm that the curated sales fact contains the expected number of
    records.
-   Run the Parquet validation module or review its validation output.
-   Check the timestamped S3 run prefix.
-   Compare the uploaded Parquet object count and total size with the
    local output.
-   Do not use the existing Glue table to validate the latest
    timestamped run until its S3 location and partition metadata have
    been corrected.

### 9. Power BI

The existing `.pbix` report uses the original sample dataset. It is not
currently an Olist dashboard.

When the Olist Glue/Athena integration is completed, the Olist report
can be built by configuring the appropriate Athena ODBC driver, data
source name, AWS region, workgroup, catalog/database, and query-results
S3 location.

The `.pbix` file is excluded from Git. Dashboard screenshots can be
added to a documentation or image folder if they do not expose private
data.

## Results and Validation

The following results are from the verified Olist pipeline
implementation and its completed run.

  Validation / Metric                                      Result
  -------------------------------------------- ------------------
  Source datasets                                               9
  Extracted records across the nine datasets            1,289,093
  Curated sales fact records                              112,650
  Curated sales fact columns                                   32
  Duplicate `(order_id, order_item_id)` keys                    0
  Required-field nulls in Parquet validation                    0
  Year/month Parquet partitions                                24
  Parquet records written                                 112,650
  Parquet files uploaded to S3                                 45
  Parquet files verified in S3                                 45
  Parquet object size verified in S3             22,679,925 bytes
  CSV files uploaded to S3                                     28
  Failed S3 uploads in verified run                             0
  Airflow tasks successful in verified run                 8 of 8

### Revenue reconciliation

  Metric                                   Value
  --------------------------- ------------------
  Item revenue (`price`)        R\$13,591,643.70
  Freight (`freight_value`)      R\$2,251,909.54
  Revenue including freight     R\$15,843,553.24
  Unique orders                           98,666
  Unique customers                        95,420
  Products                                32,951
  Sellers                                  3,095

The revenue including freight is the sum of item price and freight
value. Payment values are not added to item revenue because they
represent payment transactions and could cause double counting if
combined without controlling the data grain.

The 1,289,093 extracted-record figure is the project's recorded
post-preparation extraction total across the nine datasets. It should
not be confused with the sum of all original source-file rows before
duplicate geolocation records were removed.

These are validation results for a completed portfolio pipeline run.
They are not benchmarks of production throughput, scalability,
availability, or cost.

## Security and Cost Considerations

-   Keep `.env`, local AWS credentials, private keys, and generated
    datasets out of Git.
-   Use IAM roles or profiles and least-privilege permissions where
    possible.
-   Keep the S3 bucket private and enable appropriate encryption.
-   Do not expose the internal Spark service endpoint publicly.
-   The Airflow-to-Spark HTTP service is a demonstration integration,
    not a production-authenticated job API.
-   Do not grant broad delete permissions merely to clean up old run
    folders. The current uploader retains timestamped run outputs.
-   Configure an AWS billing budget and monitor service usage. AWS
    credits do not guarantee that every service or operation is free.
-   Athena queries can incur charges based on data scanned. Use
    appropriate partition filters and avoid querying duplicate or
    incorrect prefixes.
-   The project uses S3 as its cloud object-storage layer; it does not
    require Amazon Redshift.

## Limitations and Future Improvements

The project demonstrates an end-to-end batch data pipeline. The
following improvements are planned and are not claimed as completed:

-   Update the Glue table location and partition metadata to support the
    latest timestamped Olist Parquet runs.
-   Validate the latest Olist run through Athena after the catalog
    configuration is corrected.
-   Migrate the existing Power BI report from the sample dataset to the
    Olist analytical dataset.
-   Add incremental extraction and change data capture (CDC).
-   Add automated unit and integration tests for every transformation.
-   Persist pipeline run metadata and data-quality metrics for dynamic
    monitoring.
-   Add structured logging, alerting, retries, and failure
    notifications.
-   Add schema evolution handling and stronger data contracts.
-   Add CI/CD with GitHub Actions.
-   Manage AWS infrastructure with infrastructure as code.
-   Add production-grade authentication and authorization to internal
    services.
-   Add cloud cost and performance monitoring.
-   Improve orchestration and deployment practices for production
    workloads.

## Dataset Attribution

This project uses the Brazilian E-Commerce Public Dataset by Olist.

The dataset is distributed under the **CC BY-NC-SA 4.0** license. Review
the license terms before redistributing the dataset or derivative data.
Provide appropriate attribution and comply with the non-commercial and
share-alike conditions.

Dataset source: [Brazilian E-Commerce Public Dataset by
Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)

## Author

**Nithya Nandeep Kumar**
Aspiring Data Engineer

**Skills demonstrated:** Python | SQL | MySQL | PostgreSQL | Pandas | PySpark | AWS S3 | AWS Glue | Amazon Athena | Apache Airflow | Docker | Git | GitHub