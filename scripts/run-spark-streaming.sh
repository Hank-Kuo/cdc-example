#!/bin/bash

# Submit Spark streaming job to the cluster
docker exec -it spark-master spark-submit \
  --packages io.delta:delta-core_2.12:3.0.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
  --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.catalog.DeltaCatalog" \
  /app/src/cdc_to_delta.py