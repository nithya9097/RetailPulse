
import boto3
from pathlib import Path


# Project configuration
PROJECT_DIR = Path(__file__).resolve().parents[2]

BUCKET_NAME = "retailpulse-data-lake-223663280699"
AWS_REGION = "ap-southeast-2"

PARQUET_PREFIX = "curated/parquet/sales_fact/"

PARQUET_DIR = (
    PROJECT_DIR / "data" / "curated" / "parquet" / "sales_fact"
)


def upload_to_s3():

    print("\n" + "=" * 60)
    print("       RETAILPULSE - S3 DATA LAKE UPLOAD")
    print("=" * 60)

    s3 = boto3.client("s3", region_name=AWS_REGION)

    files_to_upload = {
        # Raw MySQL datasets
        "data/raw/customers.csv": "raw/mysql/customers.csv",
        "data/raw/orders.csv": "raw/mysql/orders.csv",
        "data/raw/order_items.csv": "raw/mysql/order_items.csv",

        # Raw PostgreSQL datasets
        "data/raw/suppliers.csv": "raw/postgresql/suppliers.csv",
        "data/raw/products.csv": "raw/postgresql/products.csv",
        "data/raw/inventory.csv": "raw/postgresql/inventory.csv",

        # Processed datasets
        "data/processed/customers.csv": "processed/customers.csv",
        "data/processed/orders.csv": "processed/orders.csv",
        "data/processed/order_items.csv": "processed/order_items.csv",
        "data/processed/suppliers.csv": "processed/suppliers.csv",
        "data/processed/products.csv": "processed/products.csv",
        "data/processed/inventory.csv": "processed/inventory.csv",

        # Curated CSV dataset
        "data/curated/sales_fact.csv": "curated/sales/sales_fact.csv",
    }

    uploaded_count = 0
    parquet_uploaded = 0
    failed_files = []

    # --------------------------------------------------
    # 1. Upload CSV files
    # --------------------------------------------------

    print("\nUploading CSV files...")

    for local_path, s3_key in files_to_upload.items():

        source_file = PROJECT_DIR / local_path

        try:
            if not source_file.is_file():
                raise FileNotFoundError(
                    f"Local file not found: {source_file}"
                )

            s3.upload_file(
                str(source_file),
                BUCKET_NAME,
                s3_key
            )

            uploaded_count += 1

            print(f"UPLOADED: {local_path}")
            print(f"S3: s3://{BUCKET_NAME}/{s3_key}")

        except Exception as error:
            failed_files.append(local_path)
            print(f"FAILED: {local_path}")
            print(f"Reason: {error}")

    # --------------------------------------------------
    # 2. Validate local Parquet output
    # --------------------------------------------------

    print("\nValidating local Parquet output...")

    if not PARQUET_DIR.is_dir():
        raise FileNotFoundError(
            f"Parquet directory not found: {PARQUET_DIR}"
        )

    parquet_files = sorted(PARQUET_DIR.rglob("*.parquet"))

    if not parquet_files:
        raise FileNotFoundError(
            f"No Parquet files found in: {PARQUET_DIR}"
        )

    expected_keys = set()

    for parquet_file in parquet_files:

        if parquet_file.stat().st_size == 0:
            raise RuntimeError(
                f"Empty Parquet file: {parquet_file}"
            )

        relative_path = parquet_file.relative_to(
            PARQUET_DIR
        ).as_posix()

        expected_keys.add(PARQUET_PREFIX + relative_path)

    print("Local Parquet files:", len(parquet_files))

    # --------------------------------------------------
    # 3. Upload current Parquet files
    # --------------------------------------------------

    print("\nUploading current Parquet files...")

    parquet_upload_failed = False

    for parquet_file in parquet_files:

        relative_path = parquet_file.relative_to(
            PARQUET_DIR
        ).as_posix()

        s3_key = PARQUET_PREFIX + relative_path

        try:
            s3.upload_file(
                str(parquet_file),
                BUCKET_NAME,
                s3_key
            )

            parquet_uploaded += 1

            print(f"UPLOADED PARQUET: {parquet_file.name}")
            print(f"S3: s3://{BUCKET_NAME}/{s3_key}")

        except Exception as error:
            parquet_upload_failed = True
            failed_files.append(str(parquet_file))

            print(f"PARQUET UPLOAD FAILED: {parquet_file}")
            print("Reason:", error)

    # --------------------------------------------------
    # 4. Remove obsolete Parquet objects
    # --------------------------------------------------

    deleted_count = 0

    if not parquet_upload_failed:

        print("\nChecking for obsolete S3 Parquet files...")

        try:
            paginator = s3.get_paginator("list_objects_v2")

            existing_keys = []

            for page in paginator.paginate(
                Bucket=BUCKET_NAME,
                Prefix=PARQUET_PREFIX
            ):
                for obj in page.get("Contents", []):

                    key = obj["Key"]

                    if (
                        key.endswith(".parquet")
                        and key not in expected_keys
                    ):
                        existing_keys.append(key)

            print("Obsolete Parquet files found:", len(existing_keys))

            for key in existing_keys:

                try:
                    s3.delete_object(
                        Bucket=BUCKET_NAME,
                        Key=key
                    )

                    deleted_count += 1
                    print("DELETED OBSOLETE:", key)

                except Exception as error:
                    failed_files.append(key)
                    print("DELETE FAILED:", key)
                    print("Reason:", error)

        except Exception as error:
            failed_files.append("Parquet cleanup")
            print("PARQUET CLEANUP FAILED:", error)

    else:
        print(
            "\nWARNING: Parquet upload failed. "
            "Skipping cleanup to preserve existing S3 data."
        )

    # --------------------------------------------------
    # 5. Final report
    # --------------------------------------------------

    print("\n" + "=" * 60)
    print("S3 UPLOAD SUMMARY")
    print("=" * 60)

    print(
        f"CSV files uploaded: "
        f"{uploaded_count}/{len(files_to_upload)}"
    )

    print(f"Parquet files uploaded: {parquet_uploaded}")
    print(f"Obsolete Parquet files deleted: {deleted_count}")
    print(f"Total failures: {len(failed_files)}")

    if failed_files:
        print("Failed operations:", failed_files)
        raise RuntimeError(
            "One or more S3 upload or cleanup operations failed!"
        )

    print("\nOVERALL STATUS: PASSED")
    print("=" * 60)


if __name__ == "__main__":
    upload_to_s3()