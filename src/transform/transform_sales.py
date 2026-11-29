
import pandas as pd
from pathlib import Path

PROCESSED_DIR = Path("data/processed")
CURATED_DIR = Path("data/curated")


def transform_sales_data():

    print("\nStarting RetailPulse sales transformation...")

    CURATED_DIR.mkdir(parents=True, exist_ok=True)

    # Load processed datasets
    customers = pd.read_csv(PROCESSED_DIR / "customers.csv")
    orders = pd.read_csv(PROCESSED_DIR / "orders.csv")
    order_items = pd.read_csv(PROCESSED_DIR / "order_items.csv")
    products = pd.read_csv(PROCESSED_DIR / "products.csv")

    # Convert order date
    orders["order_date"] = pd.to_datetime(orders["order_date"])

    # Rename product catalogue price to avoid column conflict
    products = products.rename(
        columns={"unit_price": "catalogue_price"}
    )

    # Join orders with customers
    sales = orders.merge(
        customers,
        on="customer_id",
        how="left",
        validate="many_to_one"
    )

    # Join orders with order items
    sales = sales.merge(
        order_items,
        on="order_id",
        how="inner",
        validate="one_to_many"
    )

    # Join order items with products
    sales = sales.merge(
        products,
        on="product_id",
        how="left",
        validate="many_to_one"
    )

    # Calculate item-level revenue using transaction price
    sales["line_total"] = (
        sales["quantity"] * sales["unit_price"]
    )

    # Select final analytics columns
    sales_fact = sales[
        [
            "order_id",
            "order_item_id",
            "order_date",
            "order_status",
            "payment_method",
            "customer_id",
            "first_name",
            "last_name",
            "city",
            "state",
            "product_id",
            "product_name",
            "category",
            "quantity",
            "unit_price",
            "catalogue_price",
            "line_total",
            "total_amount"
        ]
    ].copy()

    # Rename columns for clarity
    sales_fact = sales_fact.rename(
        columns={
            "unit_price": "transaction_unit_price",
            "total_amount": "order_total"
        }
    )

    # Save curated dataset
    output_file = CURATED_DIR / "sales_fact.csv"
    sales_fact.to_csv(output_file, index=False)

    print("\nSales transformation completed!")
    print("Total sales records:", len(sales_fact))
    print("Total columns:", len(sales_fact.columns))
    print(
        "Total line-item sales:",
        round(sales_fact["line_total"].sum(), 2)
    )
    print("Saved file:", output_file)

    print("\nPreview:")
    print(sales_fact.head())


if __name__ == "__main__":
    transform_sales_data()