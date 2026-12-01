
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, lpad

PROJECT_DIR = Path(__file__).resolve().parents[2]

INPUT_FILE = PROJECT_DIR / "data" / "curated" / "sales_fact.csv"

OUTPUT_DIR = (
    PROJECT_DIR / "data" / "curated" / "parquet" / "sales_fact"
)


def transform_sales_to_parquet():

    print("\n" + "=" * 65)
    print("       RETAILPULSE - OLIST PYSPARK TRANSFORMATION")
    print("=" * 65)

    if not INPUT_FILE.exists():
        raise FileNotFoundError(
            f"Input file not found: {INPUT_FILE}"
        )

    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("RetailPulseOlistSalesTransformation")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.sources.partitionOverwriteMode", "static")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        # --------------------------------------------------
        # 1. READ CURATED SALES CSV
        # --------------------------------------------------

        print("\nReading Olist sales fact CSV...")

        df = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(str(INPUT_FILE))
        )

        for zip_col in [
            "customer_zip_code_prefix",
            "seller_zip_code_prefix"]:
            df = df.withColumn(
                zip_col,
                lpad(col(zip_col).cast("string"), 5, "0"))

        input_count = df.count()

        print("Input records:", f"{input_count:,}")
        print("Input columns:", len(df.columns))

        if input_count == 0:
            raise RuntimeError("Input dataset is empty.")

        # --------------------------------------------------
        # 2. CONVERT TIMESTAMP
        # --------------------------------------------------

        print("\nConverting purchase timestamp...")

        df = df.withColumn(
            "order_purchase_timestamp",
            to_timestamp(
                col("order_purchase_timestamp"),
                "yyyy-MM-dd HH:mm:ss"
            )
        )

        invalid_timestamps = df.filter(
            col("order_purchase_timestamp").isNull()
        ).count()

        print("Invalid purchase timestamps:", invalid_timestamps)

        if invalid_timestamps > 0:
            raise RuntimeError(
                "Invalid purchase timestamps detected."
            )

        # --------------------------------------------------
        # 3. VALIDATE PARTITION COLUMNS
        # --------------------------------------------------

        print("\nValidating partition columns...")

        invalid_partitions = df.filter(
            col("order_year").isNull()
            | col("order_month").isNull()
            | (col("order_month") < 1)
            | (col("order_month") > 12)
        ).count()

        print("Invalid partition records:", invalid_partitions)

        if invalid_partitions > 0:
            raise RuntimeError(
                "Invalid year/month partition values detected."
            )

        # --------------------------------------------------
        # 4. DISPLAY DATA SCHEMA
        # --------------------------------------------------

        print("\nOlist sales fact schema:")

        df.printSchema()

        # --------------------------------------------------
        # 5. WRITE PARTITIONED PARQUET
        # --------------------------------------------------

        print("\nWriting partitioned Parquet files...")

        (
            df.write
            .mode("overwrite")
            .partitionBy("order_year", "order_month")
            .parquet(str(OUTPUT_DIR))
        )

        print("Parquet write completed.")

        # --------------------------------------------------
        # 6. READ PARQUET AND VALIDATE
        # --------------------------------------------------

        print("\nReading Parquet output...")

        parquet_df = spark.read.parquet(str(OUTPUT_DIR))

        output_count = parquet_df.count()

        print("Output records:", f"{output_count:,}")
        print("Output columns:", len(parquet_df.columns))

        if output_count != input_count:
            raise RuntimeError(
                "Parquet record count mismatch!"
            )

        if output_count == 0:
            raise RuntimeError(
                "Parquet output is empty!"
            )

        # --------------------------------------------------
        # 7. VALIDATE ORDER-ITEM KEYS
        # --------------------------------------------------

        print("\nValidating order-item keys...")

        duplicate_keys = (
            parquet_df
            .groupBy("order_id", "order_item_id")
            .count()
            .filter(col("count") > 1)
            .count()
        )

        print("Duplicate order-item keys:", duplicate_keys)

        if duplicate_keys > 0:
            raise RuntimeError(
                "Duplicate order-item keys found in Parquet."
            )

        # --------------------------------------------------
        # 8. DISPLAY PARTITION SUMMARY
        # --------------------------------------------------

        print("\nPartition summary:")

        (
            parquet_df
            .groupBy("order_year", "order_month")
            .count()
            .orderBy("order_year", "order_month")
            .show(50, truncate=False)
        )

        # --------------------------------------------------
        # 9. FINAL RESULTS
        # --------------------------------------------------

        print("\n" + "=" * 65)
        print("PYSPARK TRANSFORMATION RESULTS")
        print("=" * 65)

        print(f"Input records: {input_count:,}")
        print(f"Output records: {output_count:,}")
        print(f"Duplicate keys: {duplicate_keys:,}")

        print("\nParquet location:")
        print(OUTPUT_DIR)

        print("\nOVERALL STATUS: PASSED")
        print("=" * 65)

    finally:
        spark.stop()


if __name__ == "__main__":
    transform_sales_to_parquet()