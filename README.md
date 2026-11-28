# Spark 4.2 by example

Companion code for [Spark 4.2 by example](blog/BLOG.md). The demos use a warehouse IoT scenario to illustrate Spark SQL, Spark Connect, and Structured Streaming. Each demo has its own directory under [`src/demo`](src/demo).

## Setup

Install Python 3.11, Make, and [uv](https://docs.astral.sh/uv/getting-started/installation/). The local demos need a Java runtime supported by Spark 4.2 on your machine. The remote Spark demo needs a running Docker engine and Docker Compose. The Python dependencies include PySpark 4.2.0.

Run these commands from the repository root:

```bash
make setup
make install
```

The local demo Make targets delete `spark-warehouse/` before each run. Use that directory for disposable demo data. The remote Spark demo is the only one that uses Docker Compose.

## Demos

### Metrics and semantic modeling

```bash
make demo-semantic-modeling
```

Generates sample warehouse and sensor data and queries installation metrics through a regular view, a pre-aggregated view, and a metrics view. The demo intentionally prints errors for `SELECT *` and `ROLLUP` against a metrics view.

### Remote Spark and Unity Catalog

In one terminal, start Unity Catalog, its UI, and the Spark 4.2 Connect server:

```bash
make docker-compose-up
```

Once Spark Connect is listening, run the demo from a second terminal:

```bash
make demo-remote-spark
```

The demo connects to `sc://localhost:15002` and creates the `unity.bronze` schema and the empty Delta table `unity.bronze.warehouses` if they are missing. You can inspect the table in the [Unity Catalog UI](http://localhost:3000).

The Unity Catalog API is on port 8080. The Spark UI is on port 4040 while the Spark application is running.

To check the connection from a Python session started with `uv run python`:

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.remote("sc://localhost:15002").getOrCreate()
spark.sql("SHOW CATALOGS").show()
spark.stop()
```

Stop the stack with `make down`.

### Vector scoring and top-K retrieval

```bash
make demo-vector-function
```

### Geographical types

```bash
make demo-geo-functions
```

### Declarative Pipelines Auto CDC

```bash
make demo-declarative-pipelines-scd
```

### Python Data Source V2

```bash
make demo-data-source-v2
```
