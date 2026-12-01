
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum


PROJECT_DIR = Path(__file__).resolve().parents[2]

PARQUET_DIR = (
    PROJECT_DIR / "data" / "curated" / "parquet" / "sales_fact"
)

EXPECTED_RECORDS = 112650
EXPECTED_COLUMNS = 32

EXPECTED_ITEM_REVENUE = 13591643.70
EXPECTED_REVENUE_WITH_FREIGHT = 15843553.24


def validate_parquet():

    print("\n" + "=" * 65)
    print("RETAILPULSE - OLIST PARQUET DATA VALIDATION")
    print("=" * 65)

    if not PARQUET_DIR.exists():
        raise FileNotFoundError(
            f"Parquet directory not found: {PARQUET_DIR}"
        )

    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("RetailPulseOlistParquetValidation")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:

        # 1. Read Parquet data

        print("\nReading Olist Parquet dataset...")

        df = spark.read.parquet(str(PARQUET_DIR))

        record_count = df.count()
        column_count = len(df.columns)

        print("Records:", f"{record_count:,}")
        print("Columns:", column_count)

        # 2. Validate required columns

        required_columns = [
            "order_id",
            "order_item_id",
            "order_purchase_timestamp",
            "order_year",
            "order_month",
            "customer_id",
            "product_id",
            "seller_id",
            "price",
            "freight_value",
            "line_total",
            "line_total_with_freight",
        ]

        missing_columns = [
            name for name in required_columns
            if name not in df.columns
        ]

        # 3. Validate required values

        null_count = None

        if not missing_columns:
            null_count = df.filter(
                " OR ".join(
                    f"`{name}` IS NULL"
                    for name in required_columns
                )
            ).count()

        # 4. Validate composite order-item key

        duplicate_keys = (
            df.groupBy("order_id", "order_item_id")
            .count()
            .filter(col("count") > 1)
            .count()
        )

        # 5. Validate sales calculations

        totals = df.agg(
            spark_sum("line_total").alias("item_revenue"),
            spark_sum("freight_value").alias("freight_total"),
            spark_sum(
                "line_total_with_freight"
            ).alias("revenue_with_freight"),
        ).first()

        item_revenue = float(totals["item_revenue"] or 0)
        freight_total = float(totals["freight_total"] or 0)
        revenue_with_freight = float(
            totals["revenue_with_freight"] or 0
        )

        # 6. Validate revenue calculations row by row

        incorrect_item_revenue = df.filter(
            col("line_total") != col("price")
        ).count()

        incorrect_total_revenue = df.filter(
            col("line_total_with_freight")
            != col("price") + col("freight_value")
        ).count()

        # 7. Validate non-negative amounts

        negative_amounts = df.filter(
            (col("price") < 0)
            | (col("freight_value") < 0)
        ).count()

        # 8. Validate partition values

        invalid_partitions = df.filter(
            col("order_year").isNull()
            | col("order_month").isNull()
            | (col("order_month") < 1)
            | (col("order_month") > 12)
        ).count()

        partitions = (
            df.select("order_year", "order_month")
            .distinct()
            .orderBy("order_year", "order_month")
            .collect()
        )

        # 9. Print validation results

        print("\nDATA VALIDATION SUMMARY")
        print("-" * 45)

        print("Missing required columns:", missing_columns)
        print("Null required values:", null_count)
        print("Duplicate composite keys:", duplicate_keys)
        print("Incorrect item revenue rows:", incorrect_item_revenue)
        print("Incorrect revenue-with-freight rows:", incorrect_total_revenue)
        print("Negative price/freight rows:", negative_amounts)
        print("Invalid partition records:", invalid_partitions)

        print("\nSALES SUMMARY")
        print("-" * 45)

        print(f"Item revenue: {item_revenue:,.2f}")
        print(f"Freight total: {freight_total:,.2f}")
        print(f"Revenue including freight: {revenue_with_freight:,.2f}")

        print("\nPARTITION SUMMARY")
        print("-" * 45)

        for partition in partitions:
            print(
                f"Year: {partition['order_year']}, "
                f"Month: {partition['order_month']}"
            )

        # 10. Final validation checks

        checks = {
            "Record count": record_count == EXPECTED_RECORDS,
            "Column count": column_count == EXPECTED_COLUMNS,
            "Required columns": len(missing_columns) == 0,
            "Required null values": null_count == 0,
            "Composite key uniqueness": duplicate_keys == 0,
            "Item revenue reconciliation": abs(
                item_revenue - EXPECTED_ITEM_REVENUE
            ) < 0.01,
            "Revenue including freight": abs(
                revenue_with_freight - EXPECTED_REVENUE_WITH_FREIGHT
            ) < 0.01,
            "Item revenue calculation": incorrect_item_revenue == 0,
            "Freight calculation": incorrect_total_revenue == 0,
            "Non-negative amounts": negative_amounts == 0,
            "Partition validity": invalid_partitions == 0,
            "Expected partitions": len(partitions) == 24,
        }

        print("\nFINAL VALIDATION RESULTS")
        print("=" * 65)

        for name, passed in checks.items():
            print(
                f"{name}: {'PASSED' if passed else 'FAILED'}"
            )

        if not all(checks.values()):
            raise RuntimeError(
                "Olist Parquet validation failed!"
            )

        print("\nOVERALL STATUS: PASSED")
        print("=" * 65)

    finally:
        spark.stop()


if __name__ == "__main__":
    validate_parquet()