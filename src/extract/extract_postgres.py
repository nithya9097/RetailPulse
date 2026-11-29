
import pandas as pd
from pathlib import Path

from src.database.connections import get_postgres_engine


def extract_postgres_data():

    print("Starting RetailPulse PostgreSQL extraction...")

    engine = get_postgres_engine()

    output_dir = Path("data/raw")
    output_dir.mkdir(parents=True, exist_ok=True)

    tables = ["suppliers", "products", "inventory"]

    try:
        for table in tables:
            print(f"\nExtracting table: {table}")

            df = pd.read_sql(f"SELECT * FROM {table}", engine)

            output_file = output_dir / f"{table}.csv"
            df.to_csv(output_file, index=False)

            print(f"Rows extracted: {len(df)}")
            print(f"File saved: {output_file}")

        print("\nPostgreSQL extraction completed successfully!")

    except Exception as error:
        print("PostgreSQL extraction failed:", error)
        raise

    finally:
        engine.dispose()


if __name__ == "__main__":
    extract_postgres_data()