from pyspark import pipelines as dp
from pyspark.sql import DataFrame
from pyspark.sql.types import (
    BooleanType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

SCHEMA = StructType(
    [
        StructField("warehouse_id", LongType()),
        StructField("warehouse_name", StringType()),
        StructField("warehouse_country", StringType()),
        StructField("warehouse_active", BooleanType()),
        StructField("updated_at", TimestampType()),
        StructField("op", StringType()),
    ]
)


@dp.table
def warehouses_cdc_events() -> DataFrame:
    return spark.readStream.schema(SCHEMA).json("file:///tmp/warehouses_cdc/events")


# Declare target SDC 1 table
dp.create_streaming_table("lakehouse.default.dim_warehouses")

# Create AUTO flow to propage changes from `warehouses_cdc_events` to `dim_warehouses`
dp.create_auto_cdc_flow(
    target="lakehouse.default.dim_warehouses",
    source="warehouses_cdc_events",
    keys=["warehouse_id"],
    sequence_by="updated_at",
    apply_as_deletes="op = 'DELETE'",
    except_column_list=["op"],
    stored_as_scd_type=1,
)
