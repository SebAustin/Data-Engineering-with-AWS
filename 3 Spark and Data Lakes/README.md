# Project 3: Spark and Data Lakes with AWS Glue

## Overview
This project demonstrates building a data lake architecture using AWS Glue and Apache Spark for processing IoT sensor data from fitness devices. The solution implements a medallion architecture (Bronze/Silver/Gold) with data quality controls and privacy compliance.

## Project Structure
```
3 Spark and Data Lakes/
├── customer_landing_to_trusted.py      # Customer data processing
├── accelerometer_landing_to_trusted.py # Accelerometer data processing
├── step_trainer_trusted.py             # Step trainer data processing
├── customer_trusted_to_curated.py      # Customer data curation
├── machine_learning_curated.py         # ML dataset creation
├── *.sql files                         # SQL queries for data processing
└── *.png files                         # Architecture diagrams
```

## Data Lake Architecture

### Medallion Architecture
The project implements a three-tier data lake architecture:

#### 1. Landing Zone (Bronze)
- **Raw data ingestion** from various sources
- **No data quality checks** - preserves original data
- **Multiple formats** supported (JSON, CSV, etc.)
- **Retention policies** for compliance

#### 2. Trusted Zone (Silver)
- **Data quality validation** and cleaning
- **Privacy compliance** - only users who consented
- **Schema enforcement** and standardization
- **Deduplication** and data integrity

#### 3. Curated Zone (Gold)
- **Business-ready datasets** for analytics
- **Optimized for consumption** by downstream systems
- **Aggregated and enriched** data
- **ML-ready datasets** for model training

## Data Sources

### 1. Customer Data
- **Source**: Customer registration and profile data
- **Format**: JSON
- **Location**: `s3://stedi-lake-house-seb/customer/landing/`
- **Privacy**: Contains personal information requiring consent

### 2. Accelerometer Data
- **Source**: IoT sensors from fitness devices
- **Format**: JSON
- **Location**: `s3://stedi-lake-house-seb/accelerometer/landing/`
- **Frequency**: High-frequency sensor readings

### 3. Step Trainer Data
- **Source**: Step counting devices
- **Format**: JSON
- **Location**: `s3://stedi-lake-house-seb/step_trainer/landing/`
- **Metrics**: Step counts, timestamps, device info

## ETL Pipeline Components

### 1. Customer Data Processing (`customer_landing_to_trusted.py`)

#### Purpose
Filter customer data to include only users who have consented to share their data for research.

#### Key Features
- **Privacy Compliance**: Only processes users with `shareWithResearchAsOfDate` consent
- **Data Validation**: Ensures data quality before processing
- **Error Handling**: Graceful handling of missing or invalid data

#### Process Flow
1. **Read** customer data from landing zone
2. **Filter** users who consented to research sharing
3. **Validate** data quality and completeness
4. **Write** to trusted zone

#### Code Snippet
```python
# Filter customers who agreed to share with research
ShareWithResearch_node = Filter.apply(
    frame=CustomerLanding_node,
    f=lambda row: ("shareWithResearchAsOfDate" in row and 
                   row["shareWithResearchAsOfDate"] is not None and 
                   row["shareWithResearchAsOfDate"] != 0),
    transformation_ctx="ShareWithResearch_node",
)
```

### 2. Accelerometer Data Processing (`accelerometer_landing_to_trusted.py`)

#### Purpose
Process accelerometer data only for users who have consented to research sharing.

#### Key Features
- **Privacy Filtering**: Joins with customer trusted data
- **Data Enrichment**: Combines sensor data with user information
- **Quality Assurance**: Validates sensor data integrity

#### Process Flow
1. **Read** accelerometer data from landing zone
2. **Join** with customer trusted data by email
3. **Filter** to include only consented users
4. **Write** to trusted zone

### 3. Step Trainer Data Processing (`step_trainer_trusted.py`)

#### Purpose
Process step trainer data for users who have consented to research sharing.

#### Key Features
- **Device Matching**: Joins by serial number
- **Consent Validation**: Ensures user consent before processing
- **Data Quality**: Validates device data integrity

#### Process Flow
1. **Read** step trainer data from landing zone
2. **Join** with customer curated data by serial number
3. **Validate** user consent
4. **Write** to trusted zone

### 4. Customer Data Curation (`customer_trusted_to_curated.py`)

#### Purpose
Create enriched customer datasets by combining customer and accelerometer data.

#### Key Features
- **Data Enrichment**: Combines customer and sensor data
- **Analytics Ready**: Optimized for business intelligence
- **Privacy Compliant**: Only includes consented users

#### Process Flow
1. **Read** customer trusted data
2. **Read** accelerometer landing data
3. **Join** by email address
4. **Write** to curated zone

### 5. Machine Learning Dataset Creation (`machine_learning_curated.py`)

#### Purpose
Create ML-ready datasets by combining accelerometer and step trainer data.

#### Key Features
- **ML Optimization**: Structured for machine learning
- **Feature Engineering**: Combines sensor and step data
- **Timestamp Alignment**: Synchronizes data by timestamp

#### Process Flow
1. **Read** accelerometer trusted data
2. **Read** step trainer trusted data
3. **Join** by timestamp
4. **Write** to ML curated zone

## Data Quality and Privacy

### Privacy Controls
- **Consent Validation**: Only processes users who consented
- **Data Minimization**: Only includes necessary data
- **Access Controls**: Proper IAM permissions
- **Audit Logging**: Tracks data access and processing

### Data Quality Checks
- **Completeness**: Ensures required fields are present
- **Consistency**: Validates data formats and types
- **Accuracy**: Checks for data anomalies
- **Timeliness**: Monitors data freshness

### Error Handling
- **Graceful Degradation**: Continues processing on errors
- **Logging**: Comprehensive error logging
- **Retry Logic**: Automatic retry on transient failures
- **Alerting**: Notifications for critical errors

## AWS Glue Features

### Dynamic Frames
- **Schema Evolution**: Handles changing data schemas
- **Type Inference**: Automatic data type detection
- **Null Handling**: Robust null value processing

### Transformations
- **Filter**: Data filtering based on conditions
- **Join**: Data joining across sources
- **Map**: Data transformation operations
- **Select**: Column selection and renaming

### Data Sinks
- **S3 Integration**: Native S3 read/write operations
- **Partitioning**: Automatic data partitioning
- **Compression**: Data compression for storage efficiency
- **Format Support**: JSON, Parquet, CSV formats

## Performance Optimization

### Spark Configuration
- **Dynamic Allocation**: Automatic resource scaling
- **Memory Management**: Optimized memory usage
- **Parallel Processing**: Multi-threaded execution
- **Caching**: Intelligent data caching

### Data Partitioning
- **Time-based**: Partition by date/time
- **User-based**: Partition by user ID
- **Device-based**: Partition by device serial number
- **Custom**: Application-specific partitioning

### Storage Optimization
- **Compression**: Gzip, Snappy, LZ4 compression
- **Format Selection**: Parquet for analytics, JSON for flexibility
- **Lifecycle Policies**: Automatic data archiving
- **Cost Optimization**: Intelligent storage tiering

## Monitoring and Observability

### Metrics
- **Processing Time**: Job execution duration
- **Data Volume**: Records processed per job
- **Error Rate**: Failed record percentage
- **Resource Usage**: CPU, memory, storage utilization

### Logging
- **Structured Logging**: JSON-formatted logs
- **Log Levels**: DEBUG, INFO, WARN, ERROR
- **Correlation IDs**: Request tracing
- **Performance Metrics**: Detailed timing information

### Alerting
- **Job Failures**: Immediate failure notifications
- **Data Quality**: Quality threshold breaches
- **Performance**: SLA violations
- **Resource Usage**: High resource consumption

## Usage Instructions

### Prerequisites
1. **AWS Account** with appropriate permissions
2. **S3 Buckets** for data storage
3. **IAM Roles** for Glue execution
4. **Glue Catalog** for metadata management

### Setup
1. **Create S3 Buckets**:
   ```bash
   aws s3 mb s3://your-lake-house-bucket
   ```

2. **Set Up IAM Roles**:
   - Glue service role
   - S3 access permissions
   - Glue catalog permissions

3. **Configure Glue Jobs**:
   - Upload Python scripts
   - Set job parameters
   - Configure job properties

### Execution
1. **Manual Execution**:
   - Run jobs individually through Glue console
   - Monitor execution in real-time

2. **Scheduled Execution**:
   - Set up Glue triggers
   - Configure cron expressions
   - Monitor scheduled runs

3. **Event-Driven Execution**:
   - S3 event notifications
   - CloudWatch events
   - Custom triggers

## Data Lineage and Governance

### Data Lineage
- **Source Tracking**: Tracks data from source to destination
- **Transformation Logging**: Records all data transformations
- **Dependency Mapping**: Maps data dependencies
- **Impact Analysis**: Analyzes downstream impacts

### Data Governance
- **Data Classification**: Categorizes data by sensitivity
- **Access Controls**: Role-based access management
- **Retention Policies**: Data lifecycle management
- **Compliance**: GDPR, CCPA compliance features

## Cost Optimization

### Storage Costs
- **Lifecycle Policies**: Automatic data archiving
- **Compression**: Reduces storage requirements
- **Format Selection**: Optimizes for query patterns
- **Tiering**: Intelligent storage tier selection

### Compute Costs
- **Right-sizing**: Appropriate resource allocation
- **Spot Instances**: Cost-effective compute resources
- **Auto-scaling**: Dynamic resource adjustment
- **Job Optimization**: Efficient job design

## Lessons Learned

1. **Data Lakes** require different design patterns than data warehouses
2. **Privacy Compliance** must be built into the architecture
3. **Schema Evolution** is a key consideration for data lakes
4. **Cost Management** is critical for cloud data lakes
5. **Monitoring** is essential for production data lakes

This project demonstrates modern data lake architecture using cloud-native services and provides a scalable foundation for big data analytics and machine learning workloads.
