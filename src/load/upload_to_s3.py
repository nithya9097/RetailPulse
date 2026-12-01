
from datetime import datetime, timezone
from pathlib import Path

import boto3


# --------------------------------------------------
# PROJECT CONFIGURATION
# --------------------------------------------------

PROJECT_DIR = Path(__file__).resolve().parents[2]

BUCKET_NAME = "retailpulse-data-lake-223663280699"
AWS_REGION = "ap-southeast-2"

PARQUET_BASE_PREFIX = (
    "curated/parquet/olist_sales_fact_runs/"
)

PARQUET_DIR = (
    PROJECT_DIR
    / "data"
    / "curated"
    / "parquet"
    / "sales_fact"
)


# --------------------------------------------------
# OLIST CSV FILE MAPPING
# --------------------------------------------------

FILES_TO_UPLOAD = {

    # Original Olist source datasets
    "data/raw/olist/olist_customers_dataset.csv":
        "raw/olist/olist_customers_dataset.csv",

    "data/raw/olist/olist_geolocation_dataset.csv":
        "raw/olist/olist_geolocation_dataset.csv",

    "data/raw/olist/olist_orders_dataset.csv":
        "raw/olist/olist_orders_dataset.csv",

    "data/raw/olist/olist_order_items_dataset.csv":
        "raw/olist/olist_order_items_dataset.csv",

    "data/raw/olist/olist_order_payments_dataset.csv":
        "raw/olist/olist_order_payments_dataset.csv",

    "data/raw/olist/olist_order_reviews_dataset.csv":
        "raw/olist/olist_order_reviews_dataset.csv",

    "data/raw/olist/olist_products_dataset.csv":
        "raw/olist/olist_products_dataset.csv",

    "data/raw/olist/olist_sellers_dataset.csv":
        "raw/olist/olist_sellers_dataset.csv",

    "data/raw/olist/product_category_name_translation.csv":
        "raw/olist/product_category_name_translation.csv",

    # Extracted MySQL datasets
    "data/processed/raw_extract/mysql/customers.csv":
        "processed/raw_extract/mysql/customers.csv",

    "data/processed/raw_extract/mysql/orders.csv":
        "processed/raw_extract/mysql/orders.csv",

    "data/processed/raw_extract/mysql/order_items.csv":
        "processed/raw_extract/mysql/order_items.csv",

    "data/processed/raw_extract/mysql/order_payments.csv":
        "processed/raw_extract/mysql/order_payments.csv",

    "data/processed/raw_extract/mysql/order_reviews.csv":
        "processed/raw_extract/mysql/order_reviews.csv",

    # Extracted PostgreSQL datasets
    "data/processed/raw_extract/postgres/products.csv":
        "processed/raw_extract/postgres/products.csv",

    "data/processed/raw_extract/postgres/sellers.csv":
        "processed/raw_extract/postgres/sellers.csv",

    "data/processed/raw_extract/postgres/geolocation_clean.csv":
        "processed/raw_extract/postgres/geolocation_clean.csv",

    "data/processed/raw_extract/postgres/product_category_name_translation.csv":
        "processed/raw_extract/postgres/product_category_name_translation.csv",

    # Cleaned MySQL datasets
    "data/processed/cleaned/mysql/customers.csv":
        "processed/cleaned/mysql/customers.csv",

    "data/processed/cleaned/mysql/orders.csv":
        "processed/cleaned/mysql/orders.csv",

    "data/processed/cleaned/mysql/order_items.csv":
        "processed/cleaned/mysql/order_items.csv",

    "data/processed/cleaned/mysql/order_payments.csv":
        "processed/cleaned/mysql/order_payments.csv",

    "data/processed/cleaned/mysql/order_reviews.csv":
        "processed/cleaned/mysql/order_reviews.csv",

    # Cleaned PostgreSQL datasets
    "data/processed/cleaned/postgres/products.csv":
        "processed/cleaned/postgres/products.csv",

    "data/processed/cleaned/postgres/sellers.csv":
        "processed/cleaned/postgres/sellers.csv",

    "data/processed/cleaned/postgres/geolocation_clean.csv":
        "processed/cleaned/postgres/geolocation_clean.csv",

    "data/processed/cleaned/postgres/product_category_name_translation.csv":
        "processed/cleaned/postgres/product_category_name_translation.csv",

    # Curated sales fact
    "data/curated/sales_fact.csv":
        "curated/sales/olist_sales_fact.csv",
}


# --------------------------------------------------
# HELPER: VERIFY UPLOADED PARQUET FILES
# --------------------------------------------------

def verify_parquet_uploads(s3, uploaded_keys):

    print("\nVerifying uploaded Parquet objects...")

    verified_count = 0

    for key in uploaded_keys:

        response = s3.head_object(
            Bucket=BUCKET_NAME,
            Key=key
        )

        if response["ContentLength"] <= 0:

            raise RuntimeError(
                f"Uploaded Parquet object is empty: {key}"
            )

        verified_count += 1

    print(
        f"Verified Parquet objects: "
        f"{verified_count}/{len(uploaded_keys)}"
    )

    return verified_count


# --------------------------------------------------
# MAIN UPLOAD FUNCTION
# --------------------------------------------------

def upload_to_s3():

    print("\n" + "=" * 65)
    print("RETAILPULSE - OLIST S3 DATA LAKE UPLOAD")
    print("=" * 65)

    # --------------------------------------------------
    # 1. VALIDATE LOCAL CSV FILES
    # --------------------------------------------------

    print("\nChecking local CSV files...")

    missing_files = []

    for local_path in FILES_TO_UPLOAD:

        source_file = PROJECT_DIR / local_path

        if not source_file.is_file():

            missing_files.append(local_path)

    if missing_files:

        print("\nMissing local files:")

        for file in missing_files:
            print(" -", file)

        raise FileNotFoundError(
            "Upload stopped because configured CSV files are missing."
        )

    print(
        f"All configured CSV files are available: "
        f"{len(FILES_TO_UPLOAD)}"
    )

    # --------------------------------------------------
    # 2. VALIDATE LOCAL PARQUET FILES
    # --------------------------------------------------

    if not PARQUET_DIR.is_dir():

        raise FileNotFoundError(
            f"Parquet directory not found: {PARQUET_DIR}"
        )

    parquet_files = sorted(
        PARQUET_DIR.rglob("*.parquet")
    )

    if not parquet_files:

        raise FileNotFoundError(
            "No Parquet files found."
        )

    for file in parquet_files:

        if file.stat().st_size == 0:

            raise RuntimeError(
                f"Empty local Parquet file: {file}"
            )

    print(
        "Local Parquet files:",
        len(parquet_files)
    )

    # --------------------------------------------------
    # 3. INITIALIZE S3 CLIENT
    # --------------------------------------------------

    s3 = boto3.client(
        "s3",
        region_name=AWS_REGION
    )

    s3.head_bucket(
        Bucket=BUCKET_NAME
    )

    print("\nS3 bucket access verified.")
    print("Bucket:", BUCKET_NAME)
    print("Region:", AWS_REGION)

    # --------------------------------------------------
    # 4. CREATE UNIQUE PARQUET RUN PREFIX
    # --------------------------------------------------

    run_id = datetime.now(timezone.utc).strftime(
        "run_%Y%m%dT%H%M%SZ"
    )

    parquet_prefix = (
        PARQUET_BASE_PREFIX
        + run_id
        + "/"
    )

    print("\nParquet run folder:")
    print(parquet_prefix)

    # --------------------------------------------------
    # 5. INITIALIZE COUNTERS
    # --------------------------------------------------

    uploaded_csv = 0
    uploaded_parquet = 0

    failed_files = []
    uploaded_parquet_keys = []

    # --------------------------------------------------
    # 6. UPLOAD CSV FILES
    # --------------------------------------------------

    print("\nUploading Olist CSV datasets...")

    for local_path, s3_key in FILES_TO_UPLOAD.items():

        source_file = PROJECT_DIR / local_path

        try:

            s3.upload_file(
                str(source_file),
                BUCKET_NAME,
                s3_key
            )

            uploaded_csv += 1

            print("UPLOADED:", local_path)
            print("S3 KEY:", s3_key)

        except Exception as error:

            failed_files.append(local_path)

            print("FAILED:", local_path)
            print("Reason:", error)

    # --------------------------------------------------
    # 7. UPLOAD PARQUET FILES
    # --------------------------------------------------

    print("\nUploading Olist Parquet files...")

    for parquet_file in parquet_files:

        relative_path = parquet_file.relative_to(
            PARQUET_DIR
        ).as_posix()

        s3_key = parquet_prefix + relative_path

        try:

            s3.upload_file(
                str(parquet_file),
                BUCKET_NAME,
                s3_key
            )

            uploaded_parquet += 1

            uploaded_parquet_keys.append(s3_key)

            print(
                "UPLOADED PARQUET:",
                relative_path
            )

        except Exception as error:

            failed_files.append(str(parquet_file))

            print(
                "PARQUET UPLOAD FAILED:",
                relative_path
            )

            print("Reason:", error)

    # --------------------------------------------------
    # 8. VERIFY UPLOADED PARQUET FILES
    # --------------------------------------------------

    verified_count = 0

    if failed_files:

        print(
            "\nUpload failures detected. "
            "Skipping Parquet verification."
        )

    else:

        verified_count = verify_parquet_uploads(
            s3,
            uploaded_parquet_keys
        )

        if verified_count != len(parquet_files):

            raise RuntimeError(
                "Parquet verification count does not match "
                "the number of local files."
            )

    # --------------------------------------------------
    # 9. FINAL REPORT
    # --------------------------------------------------

    print("\n" + "=" * 65)
    print("OLIST S3 UPLOAD SUMMARY")
    print("=" * 65)

    print(
        f"CSV files uploaded: "
        f"{uploaded_csv}/{len(FILES_TO_UPLOAD)}"
    )

    print(
        f"Parquet files uploaded: "
        f"{uploaded_parquet}/{len(parquet_files)}"
    )

    print(
        f"Parquet files verified: "
        f"{verified_count}/{len(uploaded_parquet_keys)}"
    )

    print(
        "Failed uploads:",
        len(failed_files)
    )

    print("\nParquet S3 location:")

    print(
        f"s3://{BUCKET_NAME}/{parquet_prefix}"
    )

    if failed_files:

        print("\nFailed files:")

        for file in failed_files:
            print(" -", file)

        raise RuntimeError(
            "One or more S3 uploads failed."
        )

    print("\nOVERALL STATUS: PASSED")
    print("=" * 65)


# --------------------------------------------------
# SCRIPT ENTRY POINT
# --------------------------------------------------

if __name__ == "__main__":

    upload_to_s3()