
import pandas as pd
from pathlib import Path
from sqlalchemy import text

from src.database.connections import get_postgres_engine


BASE_DIR = Path(__file__).resolve().parents[2]
RAW_DIR = BASE_DIR / "data" / "raw" / "olist"

TABLE_CONFIG = {
    "olist_products_dataset.csv": "products",
    "olist_sellers_dataset.csv": "sellers",
    "olist_geolocation_dataset.csv": "geolocation",
    "product_category_name_translation.csv":
        "product_category_name_translation",
}


def load_olist_postgres():

    engine = get_postgres_engine()

    print("\nStarting Olist PostgreSQL data loading...\n")

    try:
        for file_name, table_name in TABLE_CONFIG.items():

            file_path = RAW_DIR / file_name

            if not file_path.exists():
                raise FileNotFoundError(
                    f"CSV file not found: {file_path}"
                )

            print(f"Loading: {file_name}")

            # Read CSV in chunks to reduce memory usage.
            first_chunk = True
            total_rows = 0

            for chunk in pd.read_csv(
                file_path,
                chunksize=25000
            ):

                chunk = chunk.astype(object).where(
                    pd.notna(chunk), None
                )

                chunk.to_sql(
                    name=table_name,
                    con=engine,
                    if_exists="replace" if first_chunk else "append",
                    index=False,
                    chunksize=5000,
                    method="multi"
                )

                total_rows += len(chunk)
                first_chunk = False

            with engine.connect() as connection:
                database_count = connection.execute(
                    text(f'SELECT COUNT(*) FROM "{table_name}"')
                ).scalar_one()

            print(f"Table: {table_name}")
            print(f"Rows read: {total_rows:,}")
            print(f"Rows loaded: {database_count:,}")
            print("-" * 45)

        print("\nOlist PostgreSQL loading completed successfully!")

    except Exception:
        print("\nOlist PostgreSQL loading failed!")
        raise

    finally:
        engine.dispose()


if __name__ == "__main__":
    load_olist_postgres()