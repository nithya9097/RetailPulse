
from datetime import datetime
import sys
import json
import urllib.request
from airflow.sdk import dag, task

PROJECT_PATH = "/opt/airflow/retailpulse"

if PROJECT_PATH not in sys.path:
    sys.path.insert(0, PROJECT_PATH)


@dag(
    dag_id="retailpulse_etl_pipeline",
    description="End-to-end RetailPulse data engineering pipeline",
    start_date=datetime(2026, 11, 29),
    schedule=None,
    catchup=False,
    tags=["retailpulse", "etl", "data-engineering"],
)
def retailpulse_etl_pipeline():

    @task
    def extract_mysql():
        from src.extract.extract_mysql import extract_mysql_data
        extract_mysql_data()

    @task
    def extract_postgres():
        from src.extract.extract_postgres import extract_postgres_data
        extract_postgres_data()

    @task
    def validate_raw_data():
        from src.validation.validate_raw_data import validate_raw_data
        validate_raw_data()

    @task
    def clean_data():
        from src.transform.clean_data import clean_all_datasets
        clean_all_datasets()

    @task
    def transform_sales():
        from src.transform.transform_sales import transform_sales_data
        transform_sales_data()

    @task
    def validate_sales_fact():
        from src.validation.validate_sales_fact import validate_sales_fact
        validate_sales_fact()

    @task
    def run_spark_transformation():

        print("Triggering RetailPulse Spark service...")

        request = urllib.request.Request(
            url="http://spark:7077/run-spark",
            data=b"{}",
            headers={"Content-Type": "application/json"},
            method="POST",
        )

        with urllib.request.urlopen(request, timeout=1900) as response:
            result = json.loads(response.read().decode("utf-8"))

        print("Spark service status:", result.get("status"))
        print("Spark message:", result.get("message"))
        print(result.get("stdout", ""))

        if result.get("status") != "success":
            raise RuntimeError(
                f"Spark transformation failed: {result}"
            )

        print("SPARK TASK: PASSED")

    @task
    def upload_to_s3():
        from src.load.upload_to_s3 import upload_to_s3 as upload
        upload()

    mysql_extraction = extract_mysql()
    postgres_extraction = extract_postgres()

    raw_validation = validate_raw_data()
    cleaning = clean_data()
    sales_transformation = transform_sales()
    sales_validation = validate_sales_fact()
    spark_transformation = run_spark_transformation()
    s3_upload = upload_to_s3()

    [mysql_extraction, postgres_extraction] >> raw_validation
    raw_validation >> cleaning
    cleaning >> sales_transformation
    sales_transformation >> sales_validation
    sales_validation >> spark_transformation
    spark_transformation >> s3_upload


retailpulse_etl_pipeline()