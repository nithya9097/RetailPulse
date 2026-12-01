
import pandas as pd
from pathlib import Path
from sqlalchemy import text

from src.database.connections import get_mysql_engine


BASE_DIR = Path(__file__).resolve().parents[2]
RAW_DIR = BASE_DIR / "data" / "raw" / "olist"

TABLE_CONFIG = {
    "olist_customers_dataset.csv": "customers",
    "olist_orders_dataset.csv": "orders",
    "olist_order_items_dataset.csv": "order_items",
    "olist_order_payments_dataset.csv": "order_payments",
    "olist_order_reviews_dataset.csv": "order_reviews",
}


def load_olist_mysql():

    engine = get_mysql_engine()

    print("\nStarting Olist MySQL data loading...\n")

    try:
        for file_name, table_name in TABLE_CONFIG.items():

            file_path = RAW_DIR / file_name

            if not file_path.exists():
                raise FileNotFoundError(f"CSV file not found: {file_path}")

            print(f"Loading: {file_name}")

            df = pd.read_csv(file_path)

            # Preserve missing values as SQL NULL.
            df = df.astype(object).where(pd.notna(df), None)

            # Load each table in chunks to control memory usage.
            df.to_sql(
                name=table_name,
                con=engine,
                if_exists="replace",
                index=False,
                chunksize=5000,
                method="multi"
            )

            with engine.connect() as connection:
                row_count = connection.execute(
                    text(f"SELECT COUNT(*) FROM `{table_name}`")
                ).scalar_one()

            print(f"Table: {table_name}")
            print(f"Rows loaded: {row_count:,}")
            print("-" * 45)

        print("\nOlist MySQL loading completed successfully!")

    except Exception as error:
        print("\nOlist MySQL loading failed!")
        raise

    finally:
        engine.dispose()


if __name__ == "__main__":
    load_olist_mysql()