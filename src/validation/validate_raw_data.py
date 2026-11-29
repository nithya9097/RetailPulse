
import pandas as pd
from pathlib import Path


def validate_raw_data():

    print("\n" + "=" * 60)
    print("       RETAILPULSE - RAW DATA QUALITY REPORT")
    print("=" * 60)

    raw_dir = Path("data/raw")

    expected_files = {
        "customers.csv": 5,
        "orders.csv": 5,
        "order_items.csv": 7,
        "suppliers.csv": 3,
        "products.csv": 5,
        "inventory.csv": 5
    }

    total_rows = 0
    all_passed = True

    for filename, expected_rows in expected_files.items():

        file_path = raw_dir / filename

        print(f"\nDataset: {filename}")
        print("-" * 45)

        # Check file existence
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

            print(f"Rows: {row_count}")
            print(f"Columns: {column_count}")
            print(f"Missing values: {missing_values}")
            print(f"Duplicate rows: {duplicate_rows}")
            print(f"Expected rows: {expected_rows}")

            if row_count == expected_rows:
                print("Row count check: PASSED")
            else:
                print("Row count check: FAILED")
                all_passed = False

            if missing_values == 0:
                print("Missing value check: PASSED")
            else:
                print("Missing value check: REVIEW REQUIRED")

            if duplicate_rows == 0:
                print("Duplicate check: PASSED")
            else:
                print("Duplicate check: REVIEW REQUIRED")

            print("Columns:", list(df.columns))

        except Exception as error:
            print("STATUS: FAILED")
            print("Error:", error)
            all_passed = False

    print("\n" + "=" * 60)
    print("TOTAL EXTRACTED ROWS:", total_rows)
    print("EXPECTED TOTAL ROWS: 30")

    if all_passed:
        print("OVERALL STATUS: PASSED")
    else:
        print("OVERALL STATUS: FAILED")

    print("=" * 60)

    if not all_passed:
        raise RuntimeError("Raw data validation failed!")


if __name__ == "__main__":
    validate_raw_data()