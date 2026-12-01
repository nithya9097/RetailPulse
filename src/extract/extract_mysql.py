
import pandas as pd
from pathlib import Path

from src.database.connections import get_mysql_engine


def extract_mysql_data():

    print("\nStarting Olist MySQL extraction...\n")

    engine = get_mysql_engine()

    output_dir = Path("data/processed/raw_extract/mysql")
    output_dir.mkdir(parents=True, exist_ok=True)

    tables = [
        "customers",
        "orders",
        "order_items",
        "order_payments",
        "order_reviews"
    ]

    try:
        for table in tables:
            print(f"\nExtracting table: {table}")

            query = f"SELECT * FROM {table}"
            df = pd.read_sql(query, engine)

            output_file = output_dir / f"{table}.csv"
            df.to_csv(output_file, index=False)

            print(f"Rows extracted: {len(df)}")
            print(f"Columns extracted: {len(df.columns)}")
            print(f"File saved: {output_file}")
            print("-" * 40)

        print("\nOlist MySQL extraction completed successfully!")

    except Exception:
        print("\nMySQL extraction failed!")
        raise

    finally:
        engine.dispose()


if __name__ == "__main__":
    extract_mysql_data()