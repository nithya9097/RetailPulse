
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, year, month, to_date

PROJECT_DIR = Path(__file__).resolve().parents[2]

INPUT_FILE = PROJECT_DIR / "data" / "curated" / "sales_fact.csv"

OUTPUT_DIR = (
    PROJECT_DIR / "data" / "curated" / "parquet" / "sales_fact"
)


def transform_sales_to_parquet():

    print("\n" + "=" * 60)
    print("RETAILPULSE - PYSPARK PARQUET TRANSFORMATION")
    print("=" * 60)

    if not INPUT_FILE.exists():
        raise FileNotFoundError(f"Input file not found: {INPUT_FILE}")

    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("RetailPulseSalesTransformation")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        print("\nReading curated sales CSV...")

        df = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(str(INPUT_FILE))
        )

        input_count = df.count()

        print("Input records:", input_count)
        print("Input columns:", len(df.columns))

        print("\nConverting order_date...")

        df = df.withColumn(
            "order_date",
            to_date(col("order_date"))
        )

        df = (
            df
            .withColumn("order_year", year(col("order_date")))
            .withColumn("order_month", month(col("order_date")))
        )

        print("\nData schema:")
        df.printSchema()

        print("\nWriting partitioned Parquet files...")

        (
            df.write
            .mode("overwrite")
            .partitionBy("order_year", "order_month")
            .parquet(str(OUTPUT_DIR))
        )

        print("\nReading Parquet for verification...")

        parquet_df = spark.read.parquet(str(OUTPUT_DIR))

        output_count = parquet_df.count()

        print("Output records:", output_count)
        print("Output columns:", len(parquet_df.columns))

        if output_count != input_count:
            raise RuntimeError("Parquet record count mismatch!")

        if output_count == 0:
            raise RuntimeError("Parquet output is empty!")

        print("\nParquet location:", OUTPUT_DIR)
        print("OVERALL STATUS: PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    transform_sales_to_parquet()