
import pandas as pd
from pathlib import Path

from src.database.connections import get_postgres_engine


def extract_postgres_data():

    print("\nStarting Olist PostgreSQL extraction...\n")

    engine = get_postgres_engine()

    output_dir = Path("data/processed/raw_extract/postgres")
    output_dir.mkdir(parents=True, exist_ok=True)

    tables = [
        "products",
        "sellers",
        "geolocation_clean",
        "product_category_name_translation"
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

        print("\nOlist PostgreSQL extraction completed successfully!")

    except Exception as error:
        print("\nPostgreSQL extraction failed!")
        raise

    finally:
        engine.dispose()


if __name__ == "__main__":
    extract_postgres_data()
