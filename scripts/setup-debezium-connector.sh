#!/bin/bash

# Wait for Debezium Connect to be ready
echo "Waiting for Debezium Connect to be ready..."
while ! curl -f http://localhost:8083/connectors 2>/dev/null; do
    echo "Waiting for Debezium Connect..."
    sleep 5
done

echo "Debezium Connect is ready!"

# Create the MySQL connector
echo "Creating MySQL CDC connector..."
curl -X POST \
  http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @../config/mysql-connector.json

echo "MySQL connector created successfully!"

# Check connector status
echo "Checking connector status..."
curl -X GET http://localhost:8083/connectors/mysql-connector/status

echo "Setup complete! The CDC pipeline is now running."