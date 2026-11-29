
import pandas as pd
from pathlib import Path

from src.database.connections import get_mysql_engine


def extract_mysql_data():

    engine = get_mysql_engine()

    output_dir = Path("data/raw")
    output_dir.mkdir(parents=True, exist_ok=True)

    tables = ["customers", "orders", "order_items"]

    print("\nStarting MySQL data extraction...\n")

    try:
        for table in tables:
            query = f"SELECT * FROM {table}"
            df = pd.read_sql(query, engine)

            output_file = output_dir / f"{table}.csv"
            df.to_csv(output_file, index=False)

            print(f"Table: {table}")
            print(f"Rows extracted: {len(df)}")
            print(f"Saved to: {output_file}")
            print("-" * 40)

        print("\nMySQL extraction completed successfully!")

    except Exception as error:
        print("\nMySQL extraction failed!")
        raise

    finally:
        engine.dispose()


if __name__ == "__main__":
    extract_mysql_data()
