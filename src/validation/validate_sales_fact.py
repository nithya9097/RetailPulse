
import pandas as pd
from pathlib import Path


def validate_sales_fact():

    print("\n" + "=" * 60)
    print("       RETAILPULSE - SALES FACT VALIDATION")
    print("=" * 60)

    file_path = Path("data/curated/sales_fact.csv")

    if not file_path.exists():
        raise FileNotFoundError(
            f"Sales fact file not found: {file_path}"
        )

    df = pd.read_csv(file_path)

    required_columns = [
        "order_id",
        "order_item_id",
        "quantity",
        "transaction_unit_price",
        "line_total",
        "order_total"
    ]

    missing_columns = [
        col for col in required_columns if col not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {missing_columns}"
        )

    all_passed = True

    # 1. Record count validation
    expected_records = 7
    actual_records = len(df)

    print(f"\nRecords found: {actual_records}")
    print(f"Expected records: {expected_records}")

    record_check = actual_records == expected_records
    print("Record count check:", "PASSED" if record_check else "FAILED")

    if not record_check:
        all_passed = False

    # 2. Duplicate validation
    duplicates = df["order_item_id"].duplicated().sum()

    print(f"\nDuplicate order_item_id values: {duplicates}")

    duplicate_check = duplicates == 0
    print("Duplicate check:", "PASSED" if duplicate_check else "FAILED")

    if not duplicate_check:
        all_passed = False

    # 3. Required value validation
    required_values = [
        "order_id",
        "order_item_id",
        "quantity",
        "transaction_unit_price",
        "line_total",
        "order_total"
    ]

    missing_values = df[required_values].isnull().sum().sum()

    print(f"\nMissing required values: {missing_values}")

    null_check = missing_values == 0
    print(
        "Required values check:",
        "PASSED" if null_check else "FAILED"
    )

    if not null_check:
        all_passed = False

    # 4. Line total calculation validation
    calculated_total = (
        df["quantity"] * df["transaction_unit_price"]
    )

    incorrect_totals = (
        (calculated_total - df["line_total"]).abs() > 0.01
    ).sum()

    print(f"\nIncorrect line totals: {incorrect_totals}")

    line_total_check = incorrect_totals == 0
    print(
        "Line total calculation check:",
        "PASSED" if line_total_check else "FAILED"
    )

    if not line_total_check:
        all_passed = False

    # 5. Order total consistency validation
    order_summary = df.groupby("order_id").agg(
        distinct_order_totals=("order_total", "nunique")
    )

    inconsistent_orders = (
        order_summary["distinct_order_totals"] > 1
    ).sum()

    print(
        f"\nOrders with inconsistent order totals: "
        f"{inconsistent_orders}"
    )

    consistency_check = inconsistent_orders == 0
    print(
        "Order total consistency check:",
        "PASSED" if consistency_check else "FAILED"
    )

    if not consistency_check:
        all_passed = False

    # 6. Order total reconciliation
    reconciliation = df.groupby("order_id").agg(
        line_item_total=("line_total", "sum"),
        order_total=("order_total", "first")
    ).reset_index()

    reconciliation["difference"] = (
        reconciliation["line_item_total"]
        - reconciliation["order_total"]
    )

    print("\nORDER TOTAL RECONCILIATION")
    print("-" * 60)
    print(reconciliation.to_string(index=False))

    # 7. Overall result
    print("\n" + "=" * 60)
    print(f"Total sales records: {len(df)}")
    print(
        f"Total line-item sales: "
        f"{df['line_total'].sum():.2f}"
    )

    if all_passed:
        print("OVERALL STATUS: PASSED")
    else:
        print("OVERALL STATUS: FAILED")

    print("=" * 60)

    if not all_passed:
        raise RuntimeError("Sales fact validation failed!")


if __name__ == "__main__":
    validate_sales_fact()