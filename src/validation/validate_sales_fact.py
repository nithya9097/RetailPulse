
import pandas as pd
from pathlib import Path


def validate_sales_fact():

    print("\n" + "=" * 65)
    print("       RETAILPULSE - OLIST SALES FACT VALIDATION")
    print("=" * 65)

    file_path = Path("data/curated/sales_fact.csv")

    if not file_path.exists():
        raise FileNotFoundError(
            f"Sales fact file not found: {file_path}"
        )

    df = pd.read_csv(file_path)

    all_passed = True

    def report_check(name, passed):
        nonlocal all_passed

        print(
            f"{name}: {'PASSED' if passed else 'FAILED'}"
        )

        if not passed:
            all_passed = False

    # --------------------------------------------------
    # 1. REQUIRED COLUMN VALIDATION
    # --------------------------------------------------

    required_columns = [
        "order_id",
        "order_item_id",
        "order_purchase_timestamp",
        "order_year",
        "order_month",
        "order_status",
        "customer_id",
        "customer_unique_id",
        "product_id",
        "product_category_name_english",
        "seller_id",
        "price",
        "freight_value",
        "line_total",
        "line_total_with_freight"
    ]

    missing_columns = [
        col for col in required_columns
        if col not in df.columns
    ]

    print("\n1. COLUMN VALIDATION")

    print("Total columns:", len(df.columns))
    print("Missing columns:", missing_columns)

    report_check(
        "Required columns check",
        len(missing_columns) == 0
    )

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {missing_columns}"
        )

    # --------------------------------------------------
    # 2. RECORD COUNT VALIDATION
    # --------------------------------------------------

    print("\n2. RECORD COUNT VALIDATION")

    expected_records = 112650
    actual_records = len(df)

    print(f"Expected records: {expected_records:,}")
    print(f"Actual records: {actual_records:,}")

    report_check(
        "Record count check",
        actual_records == expected_records
    )

    # --------------------------------------------------
    # 3. COMPOSITE KEY DUPLICATE VALIDATION
    # --------------------------------------------------

    print("\n3. DUPLICATE VALIDATION")

    duplicates = df.duplicated(
        subset=["order_id", "order_item_id"]
    ).sum()

    print("Duplicate order-item keys:", duplicates)

    report_check(
        "Composite key check",
        duplicates == 0
    )

    # --------------------------------------------------
    # 4. REQUIRED VALUE VALIDATION
    # --------------------------------------------------

    print("\n4. REQUIRED VALUE VALIDATION")

    required_values = [
        "order_id",
        "order_item_id",
        "order_purchase_timestamp",
        "order_year",
        "order_month",
        "order_status",
        "customer_id",
        "customer_unique_id",
        "product_id",
        "seller_id",
        "price",
        "freight_value",
        "line_total",
        "line_total_with_freight"
    ]

    missing_values = int(
        df[required_values].isnull().sum().sum()
    )

    print("Missing required values:", missing_values)

    report_check(
        "Required values check",
        missing_values == 0
    )

    # --------------------------------------------------
    # 5. REVENUE CALCULATION VALIDATION
    # --------------------------------------------------

    print("\n5. REVENUE CALCULATION VALIDATION")

    incorrect_line_totals = (
        (df["price"] - df["line_total"]).abs() > 0.01
    ).sum()

    incorrect_freight_totals = (
        (
            df["price"] + df["freight_value"]
            - df["line_total_with_freight"]
        ).abs() > 0.01
    ).sum()

    print("Incorrect item revenue calculations:",
          incorrect_line_totals)

    print("Incorrect revenue including freight:",
          incorrect_freight_totals)

    report_check(
        "Item revenue calculation",
        incorrect_line_totals == 0
    )

    report_check(
        "Freight calculation",
        incorrect_freight_totals == 0
    )

    # --------------------------------------------------
    # 6. NEGATIVE VALUE VALIDATION
    # --------------------------------------------------

    print("\n6. NUMERIC VALUE VALIDATION")

    negative_prices = (df["price"] < 0).sum()
    negative_freight = (df["freight_value"] < 0).sum()

    print("Negative item prices:", negative_prices)
    print("Negative freight values:", negative_freight)

    report_check(
        "Non-negative price check",
        negative_prices == 0
    )

    report_check(
        "Non-negative freight check",
        negative_freight == 0
    )

    # --------------------------------------------------
    # 7. DATE VALIDATION
    # --------------------------------------------------

    print("\n7. DATE VALIDATION")

    purchase_dates = pd.to_datetime(
        df["order_purchase_timestamp"],
        errors="coerce"
    )

    invalid_dates = purchase_dates.isna().sum()

    incorrect_years = (
        purchase_dates.dt.year != df["order_year"]
    ).sum()

    incorrect_months = (
        purchase_dates.dt.month != df["order_month"]
    ).sum()

    print("Invalid purchase dates:", invalid_dates)
    print("Incorrect order years:", incorrect_years)
    print("Incorrect order months:", incorrect_months)

    report_check(
        "Purchase date check",
        invalid_dates == 0
    )

    report_check(
        "Order year check",
        incorrect_years == 0
    )

    report_check(
        "Order month check",
        incorrect_months == 0
    )

    # --------------------------------------------------
    # 8. CATEGORY VALIDATION
    # --------------------------------------------------

    print("\n8. PRODUCT CATEGORY VALIDATION")

    unknown_categories = (
        df["product_category_name_english"] == "Unknown"
    ).sum()

    missing_categories = (
        df["product_category_name_english"].isna().sum()
    )

    print("Unknown category records:", unknown_categories)
    print("Missing category records:", missing_categories)

    report_check(
        "Category missing-value check",
        missing_categories == 0
    )

    # Unknown is an intentional category value,
    # so it is not treated as a validation failure.

    # --------------------------------------------------
    # 9. FINAL SALES SUMMARY
    # --------------------------------------------------

    print("\n9. SALES SUMMARY")
    print("-" * 65)

    print(f"Total order-item records: {len(df):,}")
    print(f"Unique orders: {df['order_id'].nunique():,}")
    print(f"Unique customers: {df['customer_unique_id'].nunique():,}")
    print(f"Unique products: {df['product_id'].nunique():,}")
    print(f"Unique sellers: {df['seller_id'].nunique():,}")

    print(
        f"Total item revenue: "
        f"{df['line_total'].sum():,.2f}"
    )

    print(
        f"Total freight value: "
        f"{df['freight_value'].sum():,.2f}"
    )

    print(
        f"Total revenue including freight: "
        f"{df['line_total_with_freight'].sum():,.2f}"
    )

    # --------------------------------------------------
    # 10. OVERALL VALIDATION RESULT
    # --------------------------------------------------

    print("\n" + "=" * 65)

    if all_passed:
        print("OVERALL STATUS: PASSED")
    else:
        print("OVERALL STATUS: FAILED")

    print("=" * 65)

    if not all_passed:
        raise RuntimeError(
            "Olist sales fact validation failed!"
        )


if __name__ == "__main__":
    validate_sales_fact()