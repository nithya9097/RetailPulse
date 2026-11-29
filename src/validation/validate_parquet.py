
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum

PROJECT_DIR = Path(__file__).resolve().parents[2]

PARQUET_DIR = (
    PROJECT_DIR / "data" / "curated" / "parquet" / "sales_fact"
)


def validate_parquet():

    print("\n" + "=" * 60)
    print("RETAILPULSE - PARQUET DATA VALIDATION")
    print("=" * 60)

    if not PARQUET_DIR.exists():
        raise FileNotFoundError(f"Parquet directory not found: {PARQUET_DIR}")

    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("RetailPulseParquetValidation")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        df = spark.read.parquet(str(PARQUET_DIR))

        record_count = df.count()
        column_count = len(df.columns)

        required_columns = [
            "order_id",
            "order_item_id",
            "order_date",
            "product_id",
            "quantity",
            "line_total",
            "order_year",
            "order_month",
        ]

        missing_columns = [
            name for name in required_columns if name not in df.columns
        ]

        null_count = df.filter(
            " OR ".join(f"`{name}` IS NULL" for name in required_columns)
        ).count()

        duplicate_count = (
            df.groupBy("order_item_id")
            .count()
            .filter(col("count") > 1)
            .count()
        )

        total_sales = df.agg(
            spark_sum("line_total").alias("total_sales")
        ).first()["total_sales"]

        partition_values = df.select(
            "order_year", "order_month"
        ).distinct().collect()

        print("\nRecords:", record_count)
        print("Columns:", column_count)
        print("Missing required columns:", missing_columns)
        print("Null values in required columns:", null_count)
        print("Duplicate order_item_id:", duplicate_count)
        print("Total line-item sales:", total_sales)
        print("Partitions:", [row.asDict() for row in partition_values])

        checks = {
            "Record count": record_count == 7,
            "Column count": column_count == 20,
            "Required columns": len(missing_columns) == 0,
            "Required nulls": null_count == 0,
            "Duplicate order items": duplicate_count == 0,
            "Sales total": total_sales is not None
            and abs(float(total_sales) - 15791.00) < 0.01,
            "Partition values": len(partition_values) == 1
            and partition_values[0]["order_year"] == 2026
            and partition_values[0]["order_month"] == 11,
        }

        print("\nVALIDATION RESULTS")

        for name, passed in checks.items():
            print(f"{name}: {'PASSED' if passed else 'FAILED'}")

        if not all(checks.values()):
            raise RuntimeError("Parquet validation failed!")

        print("\nOVERALL STATUS: PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    validate_parquet()