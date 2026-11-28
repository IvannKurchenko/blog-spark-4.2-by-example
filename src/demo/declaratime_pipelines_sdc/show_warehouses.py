from pyspark.sql import SparkSession


def main() -> None:
    spark = SparkSession.builder.getOrCreate()
    try:
        spark.table("lakehouse.default.dim_warehouses").orderBy("warehouse_id").show(truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
