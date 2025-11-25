from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from delta import *
import json

def create_spark_session():
    """Create Spark session with Delta Lake configuration"""
    builder = SparkSession.builder \
        .appName("CDC-MySQL-DeltaLake") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.catalog.DeltaCatalog") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    
    return configure_spark_with_delta_pip(builder).getOrCreate()

def parse_cdc_message(df):
    """Parse CDC messages from Kafka and extract change data"""
    # Parse the JSON value from Kafka
    parsed_df = df.select(
        col("key").cast("string").alias("key"),
        from_json(col("value").cast("string"), 
                 StructType([
                     StructField("before", StringType(), True),
                     StructField("after", StringType(), True),
                     StructField("op", StringType(), False),
                     StructField("ts_ms", LongType(), False),
                     StructField("table", StringType(), False)
                 ])).alias("data"),
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp")
    )
    
    # Extract nested fields
    final_df = parsed_df.select(
        col("key"),
        col("data.op").alias("operation"),
        col("data.ts_ms").alias("event_timestamp"),
        col("data.table").alias("table_name"),
        from_json(col("data.before"), StringType()).alias("before_data"),
        from_json(col("data.after"), StringType()).alias("after_data"),
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_timestamp")
    )
    
    return final_df

def process_customers_table(df):
    """Process customers table CDC events"""
    customers_schema = StructType([
        StructField("id", IntegerType(), False),
        StructField("first_name", StringType(), False),
        StructField("last_name", StringType(), False),
        StructField("email", StringType(), False),
        StructField("created_at", TimestampType(), True),
        StructField("updated_at", TimestampType(), True)
    ])
    
    customers_df = df.filter(col("table_name") == "customers")
    
    # Parse before and after data with proper schema
    customers_parsed = customers_df.select(
        col("*"),
        when(col("before_data").isNotNull(), 
             from_json(col("before_data"), customers_schema)).alias("before"),
        when(col("after_data").isNotNull(), 
             from_json(col("after_data"), customers_schema)).alias("after")
    )
    
    # For inserts and updates, use after data; for deletes, use before data
    customers_final = customers_parsed.select(
        coalesce(col("after.id"), col("before.id")).alias("id"),
        coalesce(col("after.first_name"), col("before.first_name")).alias("first_name"),
        coalesce(col("after.last_name"), col("before.last_name")).alias("last_name"),
        coalesce(col("after.email"), col("before.email")).alias("email"),
        coalesce(col("after.created_at"), col("before.created_at")).alias("created_at"),
        coalesce(col("after.updated_at"), col("before.updated_at")).alias("updated_at"),
        col("operation"),
        from_unixtime(col("event_timestamp") / 1000).cast(TimestampType()).alias("cdc_timestamp"),
        col("kafka_timestamp")
    )
    
    return customers_final

def process_products_table(df):
    """Process products table CDC events"""
    products_schema = StructType([
        StructField("id", IntegerType(), False),
        StructField("name", StringType(), False),
        StructField("description", StringType(), True),
        StructField("price", DecimalType(10,2), False),
        StructField("stock_quantity", IntegerType(), True),
        StructField("created_at", TimestampType(), True),
        StructField("updated_at", TimestampType(), True)
    ])
    
    products_df = df.filter(col("table_name") == "products")
    
    products_parsed = products_df.select(
        col("*"),
        when(col("before_data").isNotNull(), 
             from_json(col("before_data"), products_schema)).alias("before"),
        when(col("after_data").isNotNull(), 
             from_json(col("after_data"), products_schema)).alias("after")
    )
    
    products_final = products_parsed.select(
        coalesce(col("after.id"), col("before.id")).alias("id"),
        coalesce(col("after.name"), col("before.name")).alias("name"),
        coalesce(col("after.description"), col("before.description")).alias("description"),
        coalesce(col("after.price"), col("before.price")).alias("price"),
        coalesce(col("after.stock_quantity"), col("before.stock_quantity")).alias("stock_quantity"),
        coalesce(col("after.created_at"), col("before.created_at")).alias("created_at"),
        coalesce(col("after.updated_at"), col("before.updated_at")).alias("updated_at"),
        col("operation"),
        from_unixtime(col("event_timestamp") / 1000).cast(TimestampType()).alias("cdc_timestamp"),
        col("kafka_timestamp")
    )
    
    return products_final

def write_to_delta_lake(df, table_path, table_name):
    """Write CDC data to Delta Lake with upsert logic"""
    
    # Create the Delta table if it doesn't exist
    try:
        delta_table = DeltaTable.forPath(spark, table_path)
    except:
        # Table doesn't exist, create it
        df.write.format("delta").mode("overwrite").save(table_path)
        delta_table = DeltaTable.forPath(spark, table_path)
        print(f"Created new Delta table at {table_path}")
    
    # Define merge condition based on id
    merge_condition = "target.id = source.id"
    
    # Perform upsert operation
    delta_table.alias("target").merge(
        df.alias("source"),
        merge_condition
    ).whenMatchedUpdate(
        condition = "source.operation != 'd'",  # Update for non-delete operations
        set = {
            col: f"source.{col}" for col in df.columns if col not in ["operation", "cdc_timestamp", "kafka_timestamp"]
        }
    ).whenNotMatched(
        condition = "source.operation != 'd'"  # Insert for non-delete operations
    ).insertAll().execute()
    
    # Handle deletes separately
    if df.filter(col("operation") == "d").count() > 0:
        delete_ids = df.filter(col("operation") == "d").select("id").collect()
        for row in delete_ids:
            delta_table.delete(f"id = {row.id}")
    
    print(f"Successfully processed {df.count()} records for {table_name}")

def main():
    """Main CDC processing function"""
    global spark
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")
    
    # Kafka configuration
    kafka_bootstrap_servers = "localhost:9092"
    
    # Define topics to consume
    topics = [
        "mysql-server.inventory.customers",
        "mysql-server.inventory.products",
        "mysql-server.inventory.orders",
        "mysql-server.inventory.order_items"
    ]
    
    # Read from Kafka
    kafka_df = spark \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_bootstrap_servers) \
        .option("subscribe", ",".join(topics)) \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .load()
    
    # Parse CDC messages
    parsed_df = parse_cdc_message(kafka_df)
    
    # Process each table separately
    def process_batch(batch_df, batch_id):
        print(f"Processing batch {batch_id} with {batch_df.count()} records")
        
        if batch_df.count() > 0:
            # Process customers
            customers_data = process_customers_table(batch_df)
            if customers_data.count() > 0:
                write_to_delta_lake(customers_data, "/app/delta-lake/customers", "customers")
            
            # Process products
            products_data = process_products_table(batch_df)
            if products_data.count() > 0:
                write_to_delta_lake(products_data, "/app/delta-lake/products", "products")
            
            # Add similar processing for orders and order_items tables as needed
    
    # Start the streaming query
    query = parsed_df.writeStream \
        .foreachBatch(process_batch) \
        .outputMode("append") \
        .option("checkpointLocation", "/app/delta-lake/checkpoints") \
        .trigger(processingTime="10 seconds") \
        .start()
    
    print("CDC streaming job started. Waiting for data...")
    query.awaitTermination()

if __name__ == "__main__":
    main()