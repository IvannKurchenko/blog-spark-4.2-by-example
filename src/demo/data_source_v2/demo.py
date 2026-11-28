import shutil

from src.demo.data_source_v2.readings_source import ReadingsDataSource
from src.spark_provider import get_spark


CHECKPOINT = "spark-warehouse/_checkpoints/readings"


def main():
    shutil.rmtree(CHECKPOINT, ignore_errors=True)

    spark = get_spark()
    try:
        print("\n=== Streaming read -> readings_stream_table ===")
        spark.dataSource.register(ReadingsDataSource)
        stream_df = spark.readStream.format("readings").load()
        query = (
            stream_df.writeStream.option("checkpointLocation", CHECKPOINT)
            .trigger(availableNow=True)
            .toTable("readings_stream_table")
        )
        query.awaitTermination()

        spark.table("readings_stream_table").orderBy("timestamp").show(truncate=False)
        print(f"count={spark.table('readings_stream_table').count()}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
