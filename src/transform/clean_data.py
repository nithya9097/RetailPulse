
import pandas as pd
from pathlib import Path


RAW_DIR = Path("data/processed/raw_extract")
CLEANED_DIR = Path("data/processed/cleaned")


# Date columns requiring datetime conversion
DATE_COLUMNS = {
    "orders": [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date"
    ],
    "order_items": [
        "shipping_limit_date"
    ],
    "order_reviews": [
        "review_creation_date",
        "review_answer_timestamp"
    ]
}


# ZIP codes must remain strings to preserve leading zeros
ZIP_DTYPES = {
    "customers": {
        "customer_zip_code_prefix": "string"
    },
    "sellers": {
        "seller_zip_code_prefix": "string"
    },
    "geolocation_clean": {
        "geolocation_zip_code_prefix": "string"
    }
}


DATASETS = {
    "mysql": [
        "customers",
        "orders",
        "order_items",
        "order_payments",
        "order_reviews"
    ],
    "postgres": [
        "products",
        "sellers",
        "geolocation_clean",
        "product_category_name_translation"
    ]
}


def clean_dataset(df, dataset_name):

    print(f"\nCleaning dataset: {dataset_name}")

    original_rows = len(df)

    # Standardize column names
    df.columns = (
        df.columns
        .str.strip()
        .str.lower()
        .str.replace(" ", "_")
    )

    # Remove exact duplicate rows only
    before_duplicates = len(df)
    df = df.drop_duplicates()
    duplicates_removed = before_duplicates - len(df)

    # Convert configured date columns
    for column in DATE_COLUMNS.get(dataset_name, []):

        if column in df.columns:

            original_non_null = df[column].notna().sum()

            df[column] = pd.to_datetime(
                df[column],
                errors="coerce"
            )

            invalid_dates = (
                original_non_null - df[column].notna().sum()
            )

            if invalid_dates > 0:
                print(
                    f"Invalid dates in {column}: "
                    f"{invalid_dates}"
                )

    missing_values = int(df.isnull().sum().sum())

    print(f"Original rows: {original_rows:,}")
    print(f"Duplicates removed: {duplicates_removed:,}")
    print(f"Missing values preserved: {missing_values:,}")
    print(f"Final rows: {len(df):,}")

    return df


def clean_all_datasets():

    print("\n" + "=" * 65)
    print("       RETAILPULSE - OLIST DATA CLEANING")
    print("=" * 65)

    total_rows = 0
    failed_datasets = []

    for database, datasets in DATASETS.items():

        input_dir = RAW_DIR / database
        output_dir = CLEANED_DIR / database

        output_dir.mkdir(parents=True, exist_ok=True)

        for dataset in datasets:

            input_file = input_dir / f"{dataset}.csv"
            output_file = output_dir / f"{dataset}.csv"

            print("\n" + "-" * 65)
            print(f"Dataset: {database}/{dataset}")

            if not input_file.exists():
                print(f"File not found: {input_file}")
                failed_datasets.append(dataset)
                continue

            try:

                dtype_config = ZIP_DTYPES.get(dataset, {})

                df = pd.read_csv(
                    input_file,
                    dtype=dtype_config
                )

                cleaned_df = clean_dataset(
                    df,
                    dataset
                )

                cleaned_df.to_csv(
                    output_file,
                    index=False
                )

                total_rows += len(cleaned_df)

                print(f"Saved: {output_file}")

            except Exception as error:

                print(f"Cleaning failed: {error}")
                failed_datasets.append(dataset)

    print("\n" + "=" * 65)
    print(f"TOTAL CLEANED ROWS: {total_rows:,}")

    if failed_datasets:

        print("FAILED DATASETS:", failed_datasets)
        print("OVERALL STATUS: FAILED")

        raise RuntimeError(
            f"Cleaning failed for: {failed_datasets}"
        )

    print("OVERALL STATUS: PASSED")
    print("=" * 65)


if __name__ == "__main__":
    clean_all_datasets()