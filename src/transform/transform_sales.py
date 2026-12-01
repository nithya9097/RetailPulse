
import pandas as pd
from pathlib import Path


CLEANED_DIR = Path("data/processed/cleaned")
CURATED_DIR = Path("data/curated")


def load_dataset(database, filename, dtypes=None):

    file_path = CLEANED_DIR / database / filename

    if not file_path.exists():
        raise FileNotFoundError(f"Dataset not found: {file_path}")

    return pd.read_csv(file_path, dtype=dtypes)


def transform_sales_data():

    print("\n" + "=" * 65)
    print("       RETAILPULSE - OLIST SALES TRANSFORMATION")
    print("=" * 65)

    CURATED_DIR.mkdir(parents=True, exist_ok=True)

    # --------------------------------------------------
    # 1. LOAD CLEANED DATASETS
    # --------------------------------------------------

    print("\nLoading cleaned Olist datasets...")

    orders = load_dataset("mysql", "orders.csv")
    customers = load_dataset(
        "mysql",
        "customers.csv",
        {"customer_zip_code_prefix": "string"}
    )
    order_items = load_dataset("mysql", "order_items.csv")
    products = load_dataset("postgres", "products.csv")
    sellers = load_dataset(
        "postgres",
        "sellers.csv",
        {"seller_zip_code_prefix": "string"}
    )
    categories = load_dataset(
        "postgres",
        "product_category_name_translation.csv"
    )

    print("All six datasets loaded successfully.")

    original_item_rows = len(order_items)

    # --------------------------------------------------
    # 2. PREPARE DATE COLUMNS
    # --------------------------------------------------

    date_columns = [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date"
    ]

    for column in date_columns:
        orders[column] = pd.to_datetime(
            orders[column],
            errors="coerce"
        )

    order_items["shipping_limit_date"] = pd.to_datetime(
        order_items["shipping_limit_date"],
        errors="coerce"
    )

    # --------------------------------------------------
    # 3. PREPARE PRODUCT CATEGORY
    # --------------------------------------------------

    products = products.merge(
        categories,
        on="product_category_name",
        how="left",
        validate="many_to_one"
    )

    products["product_category_name_english"] = (
        products["product_category_name_english"]
        .fillna("Unknown")
    )

    # --------------------------------------------------
    # 4. JOIN ORDERS WITH CUSTOMERS
    # --------------------------------------------------

    sales = orders.merge(
        customers,
        on="customer_id",
        how="left",
        validate="one_to_one"
    )

    if sales["customer_unique_id"].isna().any():
        raise ValueError("Some orders have no matching customer.")

    print("Orders joined with customers successfully.")

    # --------------------------------------------------
    # 5. JOIN ORDERS WITH ORDER ITEMS
    # --------------------------------------------------

    sales = sales.merge(
        order_items,
        on="order_id",
        how="inner",
        validate="one_to_many"
    )

    if len(sales) != original_item_rows:
        raise ValueError(
            "Order-item row count changed during order join."
        )

    print("Orders joined with order items successfully.")

    # --------------------------------------------------
    # 6. JOIN PRODUCTS
    # --------------------------------------------------

    sales = sales.merge(
        products,
        on="product_id",
        how="left",
        validate="many_to_one",
        indicator="_product_match"
    )

    missing_products = (
        sales["_product_match"] != "both"
    ).sum()

    if missing_products:
        raise ValueError(
            f"{missing_products} order items have no matching product."
        )

    sales = sales.drop(columns="_product_match")

    print("Products joined successfully.")

    # --------------------------------------------------
    # 7. JOIN SELLERS
    # --------------------------------------------------

    sales = sales.merge(
        sellers,
        on="seller_id",
        how="left",
        validate="many_to_one",
        indicator="_seller_match"
    )

    missing_sellers = (
        sales["_seller_match"] != "both"
    ).sum()

    if missing_sellers:
        raise ValueError(
            f"{missing_sellers} order items have no matching seller."
        )

    sales = sales.drop(columns="_seller_match")

    print("Sellers joined successfully.")

    # --------------------------------------------------
    # 8. CALCULATE SALES METRICS
    # --------------------------------------------------

    # Olist does not provide a quantity column.
    # Each order-item row represents one purchased item line.

    sales["line_total"] = sales["price"]

    sales["line_total_with_freight"] = (
        sales["price"] + sales["freight_value"]
    )

    sales["order_purchase_date"] = (
        sales["order_purchase_timestamp"].dt.date
    )

    sales["order_year"] = (
        sales["order_purchase_timestamp"].dt.year
    )

    sales["order_month"] = (
        sales["order_purchase_timestamp"].dt.month
    )

    # --------------------------------------------------
    # 9. SELECT FINAL FACT TABLE COLUMNS
    # --------------------------------------------------

    fact_columns = [
        "order_id",
        "order_item_id",
        "order_purchase_timestamp",
        "order_purchase_date",
        "order_year",
        "order_month",
        "order_status",
        "customer_id",
        "customer_unique_id",
        "customer_city",
        "customer_state",
        "customer_zip_code_prefix",
        "product_id",
        "product_category_name",
        "product_category_name_english",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm",
        "seller_id",
        "seller_city",
        "seller_state",
        "seller_zip_code_prefix",
        "shipping_limit_date",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
        "price",
        "freight_value",
        "line_total",
        "line_total_with_freight"
    ]

    sales_fact = sales[fact_columns].copy()

    # --------------------------------------------------
    # 10. VALIDATE FACT TABLE
    # --------------------------------------------------

    duplicate_items = sales_fact.duplicated(
        subset=["order_id", "order_item_id"]
    ).sum()

    if duplicate_items:
        raise ValueError(
            f"Found {duplicate_items} duplicate order-item keys."
        )

    if len(sales_fact) != original_item_rows:
        raise ValueError(
            "Final sales fact row count does not match source items."
        )

    if sales_fact["line_total"].isna().any():
        raise ValueError("Missing values found in line_total.")

    # --------------------------------------------------
    # 11. SAVE CURATED SALES FACT
    # --------------------------------------------------

    output_file = CURATED_DIR / "sales_fact.csv"

    sales_fact.to_csv(
        output_file,
        index=False
    )

    # --------------------------------------------------
    # 12. DISPLAY RESULTS
    # --------------------------------------------------

    print("\n" + "=" * 65)
    print("          SALES TRANSFORMATION RESULTS")
    print("=" * 65)

    print(f"Source order-item rows: {original_item_rows:,}")
    print(f"Final sales fact rows: {len(sales_fact):,}")
    print(f"Total columns: {len(sales_fact.columns)}")
    print(f"Duplicate order-item keys: {duplicate_items:,}")

    print(
        "Total item revenue: "
        f"{sales_fact['line_total'].sum():,.2f}"
    )

    print(
        "Total freight value: "
        f"{sales_fact['freight_value'].sum():,.2f}"
    )

    print(
        "Total revenue including freight: "
        f"{sales_fact['line_total_with_freight'].sum():,.2f}"
    )

    print(
        "Products with Unknown category: "
        f"{(sales_fact['product_category_name_english'] == 'Unknown').sum():,}"
    )

    print(f"\nSaved file: {output_file}")

    print("\nSales fact preview:")
    print(sales_fact.head(5).to_string(index=False))

    print("\nOVERALL STATUS: PASSED")
    print("=" * 65)


if __name__ == "__main__":
    transform_sales_data()