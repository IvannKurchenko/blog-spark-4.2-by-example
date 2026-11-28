.PHONY: setup install format check clean clean-spark docker-compose-up down \
        demo-remote-spark demo-semantic-modeling demo-vector-function demo-geo-functions \
        demo-declarative-pipelines-scd demo-data-source-v2

setup:
	uv venv

install:
	@uv lock
	@uv sync

format:
	@black src/

check:
	@ruff check src/

clean:
	rm -rf .venv uv.lock __pycache__

clean-spark:
	rm -rf data metastore_db spark-warehouse

docker-compose-up:
	docker compose up

down:
	docker compose down

demo-remote-spark:
	@uv run app-remote-spark

demo-semantic-modeling:
	@rm -rf spark-warehouse
	@uv run app-semantic-modeling

demo-vector-function:
	@rm -rf spark-warehouse
	@uv run app-vector-function

demo-geo-functions:
	@rm -rf spark-warehouse
	@uv run app-geo-functions

demo-data-source-v2:
	@rm -rf spark-warehouse
	@uv run app-data-source-v2

ICEBERG_RUNTIME = org.apache.iceberg:iceberg-spark-runtime-4.2_2.13:1.12.0-SNAPSHOT
APACHE_SNAPSHOTS = https://repository.apache.org/snapshots/
ICEBERG_WAREHOUSE = /tmp/iceberg-warehouse

DEMO_PIPELINES_SUBMIT_ARGS = --repositories $(APACHE_SNAPSHOTS) \
	--packages $(ICEBERG_RUNTIME) \
	--conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
	--conf spark.sql.catalog.lakehouse=org.apache.iceberg.spark.SparkCatalog \
	--conf spark.sql.catalog.lakehouse.type=hadoop \
	--conf spark.sql.catalog.lakehouse.warehouse=file://$(ICEBERG_WAREHOUSE) \
	pyspark-shell

demo-declarative-pipelines-scd:
	@export SPARK_LOCAL_IP=127.0.0.1 && \
	 export PYSPARK_SUBMIT_ARGS="$(DEMO_PIPELINES_SUBMIT_ARGS)" && \
	 rm -rf spark-warehouse /tmp/warehouses_cdc /tmp/pipeline-storage $(ICEBERG_WAREHOUSE) && \
	 mkdir -p /tmp/warehouses_cdc/events && \
	 cp src/demo/declaratime_pipelines_sdc/warehouses_events.json /tmp/warehouses_cdc/events/ && \
	 uv run spark-pipelines run --spec src/demo/declaratime_pipelines_sdc/spark-pipelines.yaml && \
	 uv run app-show-warehouses
