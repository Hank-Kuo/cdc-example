# CDC Example: MySQL to Delta Lake with Debezium

This project demonstrates a complete Change Data Capture (CDC) pipeline that streams data changes from MySQL to Delta Lake using Debezium and Apache Spark.

## Architecture

```
MySQL → Debezium → Kafka → Spark Streaming → Delta Lake
```

- **MySQL**: Source database with sample e-commerce data
- **Debezium**: CDC connector that captures database changes
- **Kafka**: Message broker for streaming change events
- **Spark**: Processes CDC events and writes to Delta Lake
- **Delta Lake**: ACID-compliant data lake storage

## Prerequisites

- Docker and Docker Compose
- At least 8GB RAM available for Docker

## Quick Start

1. **Start the infrastructure:**
   ```bash
   cd cdc-example/docker
   docker-compose up -d
   ```

2. **Wait for services to be ready (about 2-3 minutes):**
   ```bash
   # Check service health
   docker-compose ps
   ```

3. **Setup Debezium connector:**
   ```bash
   cd ../scripts
   ./setup-debezium-connector.sh
   ```

4. **Start Spark streaming job:**
   ```bash
   ./run-spark-streaming.sh
   ```

5. **Test the pipeline by making database changes:**
   ```bash
   # Connect to MySQL
   docker exec -it mysql-cdc mysql -u root -pdebezium inventory
   
   # Run some test queries from examples/simulate_changes.sql
   source /docker-entrypoint-initdb.d/../examples/simulate_changes.sql
   ```

## Project Structure

```
cdc-example/
├── docker/
│   ├── docker-compose.yml          # Infrastructure setup
│   └── init-scripts/
│       └── 01-init-db.sql         # Sample database schema and data
├── config/
│   └── mysql-connector.json       # Debezium connector configuration
├── src/
│   ├── cdc_to_delta.py            # Spark streaming application
│   └── requirements.txt           # Python dependencies
├── scripts/
│   ├── setup-debezium-connector.sh # Connector setup script
│   └── run-spark-streaming.sh     # Spark job runner
└── examples/
    └── simulate_changes.sql        # Test SQL commands
```

## Services and Ports

- **MySQL**: `localhost:3306`
- **Kafka**: `localhost:9092`
- **Debezium Connect**: `localhost:8083`
- **Spark Master UI**: `localhost:8080`
- **Kafka UI**: `localhost:8090`

## Data Flow

1. **Database Changes**: MySQL captures all INSERT, UPDATE, DELETE operations in the binary log
2. **Change Capture**: Debezium connector reads the binary log and converts changes to Kafka messages
3. **Stream Processing**: Spark Structured Streaming consumes Kafka topics and processes CDC events
4. **Data Storage**: Processed data is written to Delta Lake with ACID guarantees

## Delta Lake Output

The Delta Lake tables are stored in `/app/delta-lake/` within the Spark containers:
- `customers/` - Customer dimension table
- `products/` - Product dimension table
- `orders/` - Order fact table
- `order_items/` - Order line items

## Monitoring

- **Kafka UI**: Browse topics and messages at `http://localhost:8090`
- **Spark UI**: Monitor streaming jobs at `http://localhost:8080`
- **Debezium Status**: Check connector health via REST API:
  ```bash
  curl http://localhost:8083/connectors/mysql-connector/status
  ```

## Testing

Use the provided SQL scripts to simulate database changes:

```sql
-- Insert new customer
INSERT INTO customers (first_name, last_name, email) 
VALUES ('Test', 'User', 'test@example.com');

-- Update product price
UPDATE products SET price = 999.99 WHERE id = 1;

-- Delete order (cascading to order_items)
DELETE FROM orders WHERE id = 1;
```

## Cleanup

```bash
cd docker
docker-compose down -v
```

## Troubleshooting

1. **Connector fails to start**: Check MySQL binlog configuration
2. **Spark job errors**: Verify Kafka connectivity and topic creation
3. **Data not appearing**: Check Debezium connector status and Kafka message flow
4. **Performance issues**: Adjust Spark streaming batch intervals and parallelism

## Next Steps

- Add more tables to the CDC pipeline
- Implement data quality checks
- Add schema evolution support
- Set up monitoring and alerting
- Implement data lineage tracking