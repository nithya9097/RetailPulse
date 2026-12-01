
import pandas as pd
from pathlib import Path


def validate_raw_data():

    print("\n" + "=" * 70)
    print("          RETAILPULSE - OLIST RAW DATA QUALITY REPORT")
    print("=" * 70)

    raw_dir = Path("data/processed/raw_extract")

    expected_files = {
        "mysql/customers.csv": {
            "rows": 99441,
            "columns": 5
        },
        "mysql/orders.csv": {
            "rows": 99441,
            "columns": 8
        },
        "mysql/order_items.csv": {
            "rows": 112650,
            "columns": 7
        },
        "mysql/order_payments.csv": {
            "rows": 103886,
            "columns": 5
        },
        "mysql/order_reviews.csv": {
            "rows": 99224,
            "columns": 7
        },
        "postgres/products.csv": {
            "rows": 32951,
            "columns": 9
        },
        "postgres/sellers.csv": {
            "rows": 3095,
            "columns": 4
        },
        "postgres/geolocation_clean.csv": {
            "rows": 738332,
            "columns": 5
        },
        "postgres/product_category_name_translation.csv": {
            "rows": 73,
            "columns": 2
        }
    }

    total_rows = 0
    all_passed = True

    for filename, expected in expected_files.items():

        file_path = raw_dir / filename

        print(f"\nDataset: {filename}")
        print("-" * 55)

        if not file_path.exists():
            print("STATUS: FAILED - File not found")
            all_passed = False
            continue

        try:
            df = pd.read_csv(file_path)

            row_count = len(df)
            column_count = len(df.columns)

            missing_values = int(df.isnull().sum().sum())
            duplicate_rows = int(df.duplicated().sum())

            total_rows += row_count

            print(f"Rows: {row_count:,}")
            print(f"Columns: {column_count}")
            print(f"Expected rows: {expected['rows']:,}")
            print(f"Expected columns: {expected['columns']}")
            print(f"Missing values: {missing_values:,}")
            print(f"Exact duplicate rows: {duplicate_rows:,}")

            row_passed = row_count == expected["rows"]
            column_passed = column_count == expected["columns"]
            duplicate_passed = duplicate_rows == 0

            print(
                "Row count check:",
                "PASSED" if row_passed else "FAILED"
            )

            print(
                "Column count check:",
                "PASSED" if column_passed else "FAILED"
            )

            print(
                "Exact duplicate check:",
                "PASSED" if duplicate_passed else "FAILED"
            )

            if missing_values > 0:
                print("Missing value details:")
                missing_by_column = df.isnull().sum()
                for column, count in missing_by_column.items():
                    if count > 0:
                        print(f"  {column}: {count:,}")

            print("Columns:", list(df.columns))

            if not (row_passed and column_passed and duplicate_passed):
                all_passed = False

        except Exception as error:
            print("STATUS: FAILED")
            print("Error:", error)
            all_passed = False

    expected_total = sum(
        details["rows"] for details in expected_files.values()
    )

    print("\n" + "=" * 70)
    print(f"TOTAL EXTRACTED ROWS: {total_rows:,}")
    print(f"EXPECTED TOTAL ROWS: {expected_total:,}")

    if total_rows != expected_total:
        all_passed = False

    if all_passed:
        print("OVERALL STATUS: PASSED")
    else:
        print("OVERALL STATUS: FAILED")

    print("=" * 70)

    if not all_passed:
        raise RuntimeError("Olist raw data validation failed!")


if __name__ == "__main__":
    validate_raw_data()