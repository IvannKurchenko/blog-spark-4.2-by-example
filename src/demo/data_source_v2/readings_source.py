from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta

from pyspark.sql.datasource import (
    DataSource,
    DataSourceReader,
    DataSourceStreamReader,
    InputPartition,
)
from pyspark.sql.types import StructType


# Configure at module import so logs surface in both driver and Python workers.
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s - %(message)s",
)
logger = logging.getLogger("readings")


# BLOG models `value` as VARIANT for flexibility; we use STRING here so the
# example stays focused on the V2 API rather than variant encoding.
READING_SCHEMA = (
    "reading_id STRING, sensor_id BIGINT, timestamp TIMESTAMP_NTZ, value STRING"
)

SENSOR_IDS = [1001, 1002, 1003, 1004]
EPOCH = datetime(2026, 1, 1, 0, 0, 0)
BATCH_TOTAL_ROWS = 20
STREAM_TOTAL_ROWS = 30
ROWS_PER_PARTITION = 10


@dataclass
class ReadingPartition(InputPartition):
    start: int
    end: int


class ReadingsStreamReader(DataSourceStreamReader):
    def __init__(self, schema: StructType):
        logger.info("stream.__init__: schema=%s", schema.simpleString())
        self.schema = schema

    def initialOffset(self) -> dict:
        offset = {"index": 0}
        logger.info("stream.initialOffset: -> %s", offset)
        return offset

    def latestOffset(self) -> dict:
        offset = {"index": STREAM_TOTAL_ROWS}
        logger.info("stream.latestOffset: -> %s", offset)
        return offset

    def partitions(self, start: dict, end: dict):
        start_i, end_i = int(start["index"]), int(end["index"])
        parts = [
            ReadingPartition(s, min(s + ROWS_PER_PARTITION, end_i))
            for s in range(start_i, end_i, ROWS_PER_PARTITION)
        ]
        logger.info(
            "stream.partitions: start=%d end=%d -> %d partitions",
            start_i,
            end_i,
            len(parts),
        )
        return parts

    def read(self, partition: ReadingPartition):
        logger.info("stream.read: [%d, %d)", partition.start, partition.end)
        def _reading_for_index(i: int) -> tuple:
            return (
                str(uuid.UUID(int=i)),
                SENSOR_IDS[i % len(SENSOR_IDS)],
                EPOCH + timedelta(seconds=i),
                str(round(20.0 + (i % 10) * 0.5, 2)),
            )
        for i in range(partition.start, partition.end):
            yield _reading_for_index(i)

    def commit(self, end: dict) -> None:
        logger.info("stream.commit: end=%s", end)

    def stop(self) -> None:
        logger.info("stream.stop: cleanup")


class ReadingsDataSource(DataSource):
    @classmethod
    def name(cls) -> str:
        return "readings"

    def schema(self) -> str:
        return READING_SCHEMA

    def streamReader(self, schema: StructType) -> DataSourceStreamReader:
        return ReadingsStreamReader(schema)
