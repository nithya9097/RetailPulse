
import pandas as pd
from pathlib import Path


# Project directories
RAW_DIR = Path("data/raw")
PROCESSED_DIR = Path("data/processed")

failed_datasets = []


def clean_dataset(df, dataset_name):

    print(f"\nCleaning dataset: {dataset_name}")

    # 1. Standardize column names
    df.columns = (
        df.columns
        .str.strip()
        .str.lower()
        .str.replace(" ", "_")
    )

    # 2. Remove exact duplicate rows
    before_duplicates = len(df)
    df = df.drop_duplicates()
    duplicates_removed = before_duplicates - len(df)

    # 3. Detect missing values
    missing_count = int(df.isnull().sum().sum())

    # 4. Convert date columns to datetime
    for column in df.columns:
        if column.endswith("_at") or column.endswith("_date"):
            df[column] = pd.to_datetime(
                df[column],
                errors="coerce"
            )

    print(f"Duplicates removed: {duplicates_removed}")
    print(f"Missing values found: {missing_count}")
    print(f"Final row count: {len(df)}")

    return df


def clean_all_datasets():

    PROCESSED_DIR.mkdir(parents=True, exist_ok=True)

    datasets = [
        "customers",
        "orders",
        "order_items",
        "suppliers",
        "products",
        "inventory"
    ]

    print("\nStarting RetailPulse data cleaning...")

    for dataset in datasets:

        input_file = RAW_DIR / f"{dataset}.csv"
        output_file = PROCESSED_DIR / f"{dataset}.csv"

        if not input_file.exists():
            print(f"\nFile not found: {input_file}")
            failed_datasets.append(dataset)
            continue

        try:
            df = pd.read_csv(input_file)

            cleaned_df = clean_dataset(df, dataset)

            cleaned_df.to_csv(output_file, index=False)

            print(f"Saved: {output_file}")

        except Exception as error:
            print(f"Error cleaning {dataset}: {error}")
            failed_datasets.append(dataset)

    print("\nRetailPulse data cleaning completed!")

    if failed_datasets:
        raise RuntimeError(
            f"Cleaning failed for datasets: {failed_datasets}"
        )


if __name__ == "__main__":
    clean_all_datasets()