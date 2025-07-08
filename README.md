# ShipRocket Flink Pipeline Framework

A comprehensive Apache Flink-based data processing framework for ShipRocket's NDR (Non-Delivery Report) and Shipments pipelines. This framework provides a robust, scalable solution for real-time data processing with multi-database support and Kafka integration.

## 📋 Table of Contents

- [🚀 Quick Start](#-quick-start)
- [🏗️ Architecture Overview](#️-architecture-overview)
- [🔧 Pipeline Types](#-pipeline-types)
- [📊 Data Flow](#-data-flow)
- [⚙️ Configuration](#️-configuration)
- [🛠️ Development Guide](#️-development-guide)
- [🚀 Deployment](#-deployment)
- [📈 Performance & Monitoring](#-performance--monitoring)
- [🧪 Testing](#-testing)
- [📁 Project Structure](#-project-structure)

## 🚀 Quick Start

### Prerequisites
- **Java 11 or higher**
- **Apache Maven 3.6+**
- **Apache Kafka** (with Schema Registry)
- **MySQL Database** (5.7+)
- **Python 3.7+** (for load testing)

### Installation & Running

#### **1. Build the Project**
```bash
mvn clean package
```

#### **2. Run the Application**
```bash
# Run all pipelines
./run.sh

# Run specific pipeline
./run.sh ndr
./run.sh shipments

# Show help
./run.sh help
```

#### **3. Direct JAR Execution**
```bash
# Run all pipelines
java -jar target/flink-pipeline-1.0.0.jar all

# Run specific pipeline
java -jar target/flink-pipeline-1.0.0.jar ndr
java -jar target/flink-pipeline-1.0.0.jar shipments
```

## 🏗️ Architecture Overview

### **Core Components**

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Kafka Input   │    │  Flink Streams  │    │  Kafka Output   │
│   (Avro Data)   │───▶│  (Processing)   │───▶│   (Enriched)    │
└─────────────────┘    └─────────────────┘    └─────────────────┘
                              │
                              ▼
                       ┌─────────────────┐
                       │   Database      │
                       │  (Enrichment)   │
                       └─────────────────┘
```

### **Key Architecture Features**

- **Multi-Database Support**: Primary and fallback database connections
- **Connection Pooling**: HikariCP for efficient database connections
- **Batch Processing**: Optimized batch operations for high throughput
- **Fault Tolerance**: Automatic failover and error handling
- **Real-time Streaming**: Apache Flink for stream processing
- **Schema Registry**: Avro schema management for data consistency

## 🔧 Pipeline Types

### **1. NDR Pipeline (Non-Delivery Report)**

Processes delivery failure data with complex business logic for retry management.

#### **Key Features:**
- **Multi-attempt Processing**: Handles 1st, 2nd, 3rd delivery attempts
- **Status Mapping**: Maps internal statuses to ShipRocket status codes
- **Buyer/Seller Interaction**: Tracks positive requests and reattempts
- **Real-time Enrichment**: Enriches data with shipment and courier information

#### **Business Logic:**
```java
// Example: NDR processing logic
if (ndrAttempt == 1) {
    // First attempt - check buyer positive request
    if (buyerPositiveRequest) {
        routeToRetryTopic();
    } else {
        routeToFallbackTopic();
    }
} else if (ndrAttempt == 2) {
    // Second attempt - check seller reattempt request
    if (sellerReattemptRequest) {
        routeToRetryTopic();
    } else {
        routeToFallbackTopic();
    }
}
```

#### **Data Enrichment:**
- NDR history tracking (first, second, third NDR raised)
- Buyer positive request tracking
- Seller reattempt request tracking
- Shipment and courier information
- Payment method and zone classification

### **2. Shipments Pipeline**

Processes shipment data with comprehensive enrichment for tracking and analytics.

#### **Key Features:**
- **Shipment Status Tracking**: Real-time status updates
- **Courier Information**: AWB and courier details enrichment
- **Payment Processing**: COD/Prepaid classification
- **Zone Classification**: Surface/Air mode determination

#### **Data Enrichment:**
- Shipment status and tracking information
- Courier and AWB details
- Payment method classification
- Zone and delivery mode information
- Order and company details

## 📊 Data Flow

### **1. Input Processing**
```
Kafka Topic (Avro) → Deserialization → Validation → Stream Processing
```

### **2. Stream Processing**
```
Flink Stream → Batch Processing → Business Logic → Database Enrichment
```

### **3. Data Enrichment**
```
Database Query → Multi-DB Support → Optimized Queries → Enriched Data
```

### **4. Output Generation**
```
Enriched Data → Avro Serialization → Topic Routing → Kafka Output
```

### **5. Error Handling**
```
Failed Records → Fallback Topics → Error Logging → Monitoring
```

## ⚙️ Configuration

### **Main Configuration File**
`src/main/resources/application-prod.properties`

### **Kafka Configuration**
```properties
# Kafka Connection
kafka.bootstrap.servers=localhost:9092
kafka.schema.registry.url=http://localhost:8081
kafka.group.id=flink-pipeline-group
kafka.specific.avro.reader=true
kafka.starting.offset=COMMITTED

# NDR Pipeline Topics
ndr.kafka.topic.input=source_multichannel_avro_deb3.multichannel.ndr_data
ndr.kafka.topic.fallback=ndr-fallback-production
ndr.kafka.group.id=ndr-flink-group

# Shipments Pipeline Topics
shipments.kafka.topic.input=shipments-input-topic
shipments.kafka.topic.fallback=shipments-fallback-topic
shipments.kafka.group.id=shipments-flink-group
```

### **Database Configuration**
```properties
# Primary Database
primary.db.url=jdbc:mysql://localhost:3306/multichannel
primary.db.username=username
primary.db.password=password
primary.db.pool.size=10

# Fallback Database
fallback.db.url=jdbc:mysql://localhost:3306/multichannel_fallback
fallback.db.username=username
fallback.db.password=password
fallback.db.pool.size=5

# Connection Pool Settings
primary.db.connection.timeout=30000
primary.db.idle.timeout=600000
primary.db.max.lifetime=1800000
```

### **Pipeline Configuration**
```properties
# NDR Pipeline
ndr.enabled=true
ndr.batch.size.limit=100
ndr.parallelism=2
ndr.max.parallelism=10

# Shipments Pipeline
shipments.enabled=true
shipments.batch.size.limit=100
shipments.parallelism=2
shipments.max.parallelism=10
```

## 🛠️ Development Guide

### **Project Structure**
```
src/main/java/com/shiprocket/flink/
├── config/                    # Configuration management
│   ├── Config.java           # Main configuration loader
│   ├── DatabaseConfig.java   # Database configuration
│   ├── KafkaConfig.java      # Kafka configuration
│   └── NDRConfig.java        # NDR-specific configuration
├── constants/                 # Application constants
│   ├── AppConstants.java     # General constants
│   ├── FieldConstants.java   # Field mappings
│   ├── NDRStatusMapping.java # NDR status mappings
│   └── StaticData.java       # Static data mappings
├── db/                       # Database management
│   ├── HikariCPManager.java  # Connection pool management
│   └── MultiDatabaseManager.java # Multi-DB support
├── pipeline/                 # Pipeline implementations
│   ├── AbstractPipeline.java # Base pipeline class
│   ├── BasePipeline.java     # Common pipeline functionality
│   ├── NDRPipeline.java      # NDR pipeline implementation
│   ├── ShipmentsPipeline.java # Shipments pipeline
│   ├── PipelineFactory.java  # Pipeline creation factory
│   ├── PipelineManager.java  # Pipeline execution management
│   └── PipelineType.java     # Pipeline type enumeration
├── processor/                # Data processors
│   ├── NDRBatchProcessor.java    # NDR batch processing
│   └── ShipmentsBatchProcessor.java # Shipments processing
├── stream/                   # Stream management
│   └── DataStream.java       # Flink data stream handling
├── util/                     # Utility classes
│   ├── AvroBigDecimalUtil.java   # Avro decimal handling
│   ├── CustomTopicSerializer.java # Custom serialization
│   ├── DateTimeUtils.java        # Date/time utilities
│   ├── FileUtil.java             # File operations
│   ├── NDRQueryUtil.java         # Legacy NDR queries
│   ├── OptimizedNDRQueryUtil.java # Optimized NDR queries
│   ├── OutputSchemaGenerator.java # Schema generation
│   ├── SchemaUtil.java           # Avro schema management
│   ├── ShipmentsQueryUtil.java   # Shipments queries
│   ├── ShipmentsTopicSerializer.java # Shipments serialization
│   └── StreamUtils.java          # Stream utilities
└── Main.java                # Application entry point

src/main/resources/
├── application-prod.properties    # Main configuration
├── logback.xml              # Logging configuration
├── *.avsc                   # Avro schemas
└── static/                  # Static resources
```

### **Adding New Pipelines**

1. **Create Pipeline Class**
```java
public class NewPipeline extends AbstractPipeline {
    @Override
    public void processData() {
        // Implement processing logic
    }
    
    @Override
    public void enrichData() {
        // Implement enrichment logic
    }
}
```

2. **Add to PipelineType Enum**
```java
public enum PipelineType {
    NDR, SHIPMENTS, NEW_PIPELINE
}
```

3. **Update PipelineFactory**
```java
public static AbstractPipeline createPipeline(PipelineType type) {
    switch (type) {
        case NEW_PIPELINE:
            return new NewPipeline();
        // ... other cases
    }
}
```

4. **Add Configuration**
```properties
new.pipeline.enabled=true
new.pipeline.kafka.topic.input=new-input-topic
new.pipeline.kafka.topic.output=new-output-topic
```

### **Database Query Optimization**

The framework uses two approaches:

#### **Legacy Approach (NDRQueryUtil)**
- Multiple SQL queries with complex CTEs
- Business logic in SQL
- Higher database load

#### **Optimized Approach (OptimizedNDRQueryUtil)**
- **Single comprehensive SQL query**
- **Business logic in Java**
- **Minimal database load**
- **Better performance and maintainability**

```java
// Optimized query example
String query = """
    SELECT 
        nd.id as ndr_id, 
        nd.shipment_id, 
        nd.status,
        -- ... all required fields
    FROM ndr_data nd 
    LEFT JOIN ndr_history nh ON nd.id = nh.ndr_id 
    LEFT JOIN shipments s ON nd.shipment_id = s.id 
    WHERE nd.id IN (%s)
    """;
```

## 🚀 Deployment

### **Local Development**
```bash
# Build project
mvn clean package

# Run with local configuration
./run.sh ndr
```

### **Production Deployment**
```bash
# 1. Configure production settings
cp application-prod.properties application-prod.properties
# Edit application-prod.properties with production values

# 2. Build production JAR
mvn clean package -DskipTests

# 3. Deploy and run
java -jar target/flink-pipeline-1.0.0.jar all
```

### **Environment Variables**
```bash
# Database
export PRIMARY_DB_HOST=your-db-host
export PRIMARY_DB_PORT=3306
export PRIMARY_DB_NAME=multichannel
export PRIMARY_DB_USERNAME=your-username
export PRIMARY_DB_PASSWORD=your-password

# Kafka
export KAFKA_BOOTSTRAP_SERVERS=your-kafka-servers
export SCHEMA_REGISTRY_URL=your-schema-registry

# Pipeline
export NDR_PIPELINE_ENABLED=true
export SHIPMENTS_PIPELINE_ENABLED=true
```

## 📈 Performance & Monitoring

### **Performance Features**
- **Connection Pooling**: HikariCP with optimized settings
- **Batch Processing**: Configurable batch sizes for throughput
- **Parallelism**: Configurable Flink parallelism
- **Optimized Queries**: Single-query approach for NDR enrichment
- **Memory Management**: Efficient data structures and processing

### **Connection Pool Configuration**
```properties
# Pool Settings
minimum.idle=2
maximum.pool.size=10
idle.timeout=300000        # 5 minutes
max.lifetime=1800000       # 30 minutes
connection.timeout=30000   # 30 seconds
```

### **Monitoring**
- **Application Logs**: Comprehensive logging with Logback
- **Flink Web UI**: Stream monitoring at `http://localhost:8081`
- **Kafka Consumer Groups**: Lag monitoring
- **Database Metrics**: Connection pool and query performance

### **Error Handling**
- **Database Failover**: Automatic fallback to secondary database
- **Dead Letter Queue**: Failed records sent to fallback topics
- **Retry Logic**: Configurable retry attempts
- **Graceful Degradation**: Partial success support

## 🧪 Testing

### **Load Testing**
```bash
# Install Python dependencies
pip install -r requirements.txt

# Run NDR query load tests
python test_serial_ndr_query.py --total-ndr-ids 1000 --batch-size 100

# Parallel execution test
python test_serial_ndr_query.py --execution-mode parallel --max-workers 8 --total-ndr-ids 1000 --batch-size 100
```

### **Load Testing Features**
- **Serial/Parallel Execution**: Test both execution modes
- **Batch Processing**: Configurable batch sizes
- **Performance Metrics**: Duration, throughput, success rates
- **Database Testing**: Connection pool and query performance
- **Kafka Integration**: Real NDR IDs from Kafka topics

### **Test Results**
The load testing script provides comprehensive metrics:
- Total duration and batches per second
- Average, min, max, and median processing times
- Success rates and error counts
- Rows returned and throughput statistics

## 📁 Project Structure

### **Key Files**
```
├── run.sh                    # Main execution script
├── pom.xml                   # Maven configuration
├── requirements.txt          # Python dependencies
├── test_serial_ndr_query.py # Load testing script
├── production-env-template.txt # Production environment template
└── README.md                # This documentation
```

### **Configuration Files**
- `application-prod.properties`: Main application configuration
- `logback.xml`: Logging configuration
- `*.avsc`: Avro schema definitions

### **Build Artifacts**
- `target/flink-pipeline-1.0.0.jar`: Main application JAR
- `target/classes/`: Compiled classes
- `target/dependency/`: Maven dependencies

## 🔍 Troubleshooting

### **Common Issues**

#### **1. Database Connection Issues**
```bash
# Check database connectivity
mysql -h your-host -u your-user -p your-database

# Verify connection pool settings
# Check application-prod.properties for correct database URLs
```

#### **2. Kafka Connection Issues**
```bash
# Check Kafka connectivity
kafka-console-consumer.sh --topic your-topic --bootstrap-server your-kafka-server

# Verify Schema Registry
curl http://your-schema-registry-url
```

#### **3. JAR File Not Found**
```bash
# Rebuild the project
mvn clean package

# Verify JAR exists
ls -la target/flink-pipeline-1.0.0.jar
```

#### **4. Memory Issues**
```bash
# Increase JVM heap size
java -Xmx4g -jar target/flink-pipeline-1.0.0.jar all
```

### **Log Analysis**
```bash
# Monitor application logs
tail -f logs/flink-pipeline.log

# Search for errors
grep -i error logs/flink-pipeline.log

# Monitor specific pipeline
tail -f logs/flink-pipeline.log | grep NDR
```

## 📄 License

This project is proprietary to ShipRocket.

---

**For technical support or questions, contact the development team.**

**Last Updated**: January 2025  
**Version**: 1.0.0  
**Framework**: Apache Flink + Kafka + MySQL 