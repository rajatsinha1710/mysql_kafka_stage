#!/bin/bash

# Test Runner Script for ShipRocket Flink Pipeline
# Uses application-test.properties for configuration

echo "🧪 ShipRocket Flink Pipeline Test Runner"
echo "=========================================="

# Check if application-test.properties exists
if [ ! -f "src/main/resources/application-test.properties" ]; then
    echo "❌ Error: application-test.properties not found!"
    echo "Please create src/main/resources/application-test.properties with test configuration"
    exit 1
fi

echo "✅ Found application-test.properties"

# Build the project
echo "🔨 Building project..."
mvn clean package 

if [ $? -ne 0 ]; then
    echo "❌ Build failed!"
    exit 1
fi

echo "✅ Build successful"

# Run tests
echo ""
echo "🚀 Running tests..."
echo ""

# Run Simple Connection Test
echo "📋 Running Simple Connection Test..."
java -Dtest.mode=true -cp /Users/rajatsinha/Desktop/mysql_kafka_stage/target/merged_stream_shipments_v1_final-1.20-SNAPSHOT.jar com.shiprocket.flink.test.SimpleConnectionTest

if [ $? -eq 0 ]; then
    echo "✅ Simple Connection Test completed"
else
    echo "❌ Simple Connection Test failed"
fi

echo ""

# Run NDR Query Test
echo "📋 Running NDR Query Test..."
java -Dtest.mode=true -cp /Users/rajatsinha/Desktop/mysql_kafka_stage/target/merged_stream_shipments_v1_final-1.20-SNAPSHOT.jar com.shiprocket.flink.test.TestRunner

if [ $? -eq 0 ]; then
    echo "✅ NDR Query Test completed"
else
    echo "❌ NDR Query Test failed"
    exit 1
fi

# Run Database Connection Retry Test
echo "📋 Running Database Connection Retry Test..."
java -Dtest.mode=true -cp /Users/rajatsinha/Desktop/mysql_kafka_stage/target/merged_stream_shipments_v1_final-1.20-SNAPSHOT.jar com.shiprocket.flink.test.DatabaseConnectionTest

if [ $? -eq 0 ]; then
    echo "✅ Database Connection Retry Test completed"
else
    echo "❌ Database Connection Retry Test failed"
    exit 1
fi

# Run NDR Database Test
echo "📋 Running NDR Database Test..."
java -Dtest.mode=true -cp /Users/rajatsinha/Desktop/mysql_kafka_stage/target/merged_stream_shipments_v1_final-1.20-SNAPSHOT.jar com.shiprocket.flink.test.NDRDatabaseTest

if [ $? -eq 0 ]; then
    echo "✅ NDR Database Test completed"
else
    echo "❌ NDR Database Test failed"
    exit 1
fi

echo ""
echo "🏁 All tests completed!" 