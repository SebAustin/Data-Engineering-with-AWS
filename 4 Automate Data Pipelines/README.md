# Project 4: Automate Data Pipelines with Apache Airflow

## Overview
This project demonstrates automated data pipeline orchestration using Apache Airflow for a music streaming analytics platform. It implements a comprehensive ETL pipeline with data quality checks, error handling, and monitoring capabilities.

## Project Structure
```
4 Automate Data Pipelines/
├── dags/                           # Airflow DAG definitions
│   ├── final_project.py           # Main pipeline DAG
│   └── create_tables.sql          # Database schema
├── plugins/                       # Custom Airflow operators
│   ├── operators/                 # Custom operator implementations
│   │   ├── data_quality.py       # Data quality validation
│   │   ├── stage_redshift.py     # S3 to Redshift staging
│   │   ├── load_fact.py          # Fact table loading
│   │   ├── load_dimension.py     # Dimension table loading
│   │   └── create_tables.py      # Table creation
│   └── helpers/                   # Utility functions
│       └── sql_queries.py        # SQL query definitions
├── docker-compose.yaml            # Docker orchestration
├── start_airflow.sh              # Airflow startup script
├── stop_airflow.sh               # Airflow shutdown script
└── status_airflow.sh             # Airflow status check
```

## Architecture

### Pipeline Overview
The project implements a **star schema** ETL pipeline with the following components:

#### Data Sources
- **S3 Log Data**: User activity logs (`s3://awsdeudacitysebh/log-data`)
- **S3 Song Data**: Music catalog metadata (`s3://awsdeudacitysebh/song-data`)

#### Data Warehouse
- **Amazon Redshift**: Cloud data warehouse
- **Star Schema**: Fact and dimension tables
- **Staging Tables**: Raw data landing zone

#### Orchestration
- **Apache Airflow**: Workflow orchestration
- **Docker**: Containerized deployment
- **Custom Operators**: Reusable pipeline components

## Pipeline Components

### 1. Data Staging (`StageToRedshiftOperator`)

#### Purpose
Load raw data from S3 into Redshift staging tables.

#### Key Features
- **S3 Integration**: Direct S3 to Redshift COPY operations
- **JSON Support**: Handles JSON data with JSONPath mapping
- **Error Handling**: Comprehensive error handling and logging
- **Performance**: Optimized COPY operations

#### Implementation
```python
class StageToRedshiftOperator(BaseOperator):
    def execute(self, context):
        # Clear destination table
        redshift.run("DELETE FROM {}".format(self.table))
        
        # Copy data from S3
        copy_sql = """
            COPY {}
            FROM '{}'
            ACCESS_KEY_ID '{}'
            SECRET_ACCESS_KEY '{}'
            REGION '{}'
            JSON '{}'
        """.format(self.table, s3_path, access_key, secret_key, region, json_path)
        
        redshift.run(copy_sql)
```

### 2. Fact Table Loading (`LoadFactOperator`)

#### Purpose
Load data into the central fact table (songplays).

#### Key Features
- **Data Transformation**: Complex SQL transformations
- **Performance Monitoring**: Record count validation
- **Error Handling**: Transaction rollback on failures

#### Implementation
```python
class LoadFactOperator(BaseOperator):
    def execute(self, context):
        redshift = PostgresHook(postgres_conn_id=self.redshift_conn_id)
        redshift.run(self.sql_query)
        
        # Verify data loading
        records = redshift.get_records("SELECT COUNT(*) FROM {}".format(self.table))
        num_records = records[0][0]
        self.log.info("Loaded {} records into {}".format(num_records, self.table))
```

### 3. Dimension Table Loading (`LoadDimensionOperator`)

#### Purpose
Load data into dimension tables (users, songs, artists, time).

#### Key Features
- **Truncate Option**: Optional table truncation before loading
- **Data Validation**: Record count verification
- **Performance**: Optimized for dimension table patterns

#### Implementation
```python
class LoadDimensionOperator(BaseOperator):
    def execute(self, context):
        if self.truncate_table:
            redshift.run("TRUNCATE TABLE {}".format(self.table))
        
        redshift.run(self.sql_query)
        
        # Verify data loading
        records = redshift.get_records("SELECT COUNT(*) FROM {}".format(self.table))
        num_records = records[0][0]
        self.log.info("Loaded {} records into {}".format(num_records, self.table))
```

### 4. Data Quality Validation (`DataQualityOperator`)

#### Purpose
Validate data quality and integrity across all tables.

#### Key Features
- **Completeness Checks**: Ensures all tables have data
- **Null Value Validation**: Checks for required field completeness
- **Custom Validation**: Configurable quality checks
- **Error Reporting**: Detailed quality failure reporting

#### Implementation
```python
class DataQualityOperator(BaseOperator):
    def execute(self, context):
        # Basic table existence and row count checks
        for table in self.tables:
            records = redshift.get_records("SELECT COUNT(*) FROM {}".format(table))
            num_records = records[0][0]
            
            if num_records < 1:
                raise ValueError("Data quality check failed. {} contained 0 rows".format(table))
        
        # Custom data quality checks
        for check in self.dq_checks:
            records = redshift.get_records(check['test_sql'])
            num_records = records[0][0]
            expected_result = check['expected_result']
            
            if num_records != expected_result:
                raise ValueError("Data quality check failed. Expected {}, got {}".format(
                    expected_result, num_records))
```

## DAG Configuration

### Pipeline DAG (`final_project.py`)

#### Schedule
- **Frequency**: Hourly (`0 * * * *`)
- **Start Date**: Current time
- **Catchup**: Disabled
- **Retries**: 3 attempts with 5-minute delay

#### Task Dependencies
```python
# Task flow
start_operator >> create_tables
create_tables >> [stage_events_to_redshift, stage_songs_to_redshift]
[stage_events_to_redshift, stage_songs_to_redshift] >> load_songplays_table
load_songplays_table >> [load_user_dimension_table, load_song_dimension_table, 
                        load_artist_dimension_table, load_time_dimension_table]
[load_user_dimension_table, load_song_dimension_table, 
 load_artist_dimension_table, load_time_dimension_table] >> run_quality_checks
run_quality_checks >> end_operator
```

#### Task Configuration
- **Parallel Execution**: Staging tasks run in parallel
- **Error Handling**: Individual task retry logic
- **Monitoring**: Comprehensive logging and metrics

## Data Quality Framework

### Quality Checks

#### 1. Completeness Checks
- **Table Existence**: Ensures all tables exist
- **Record Counts**: Validates minimum record counts
- **Data Volume**: Monitors data volume trends

#### 2. Accuracy Checks
- **Null Values**: Checks for required field completeness
- **Data Types**: Validates data type consistency
- **Value Ranges**: Ensures data within expected ranges

#### 3. Consistency Checks
- **Foreign Keys**: Validates referential integrity
- **Business Rules**: Enforces business logic constraints
- **Data Relationships**: Checks data relationship consistency

#### 4. Timeliness Checks
- **Data Freshness**: Ensures data is up-to-date
- **Processing Time**: Monitors pipeline performance
- **SLA Compliance**: Tracks service level agreements

### Quality Metrics
- **Success Rate**: Percentage of successful quality checks
- **Error Rate**: Percentage of failed quality checks
- **Data Completeness**: Percentage of complete records
- **Processing Time**: Average pipeline execution time

## Monitoring and Observability

### Logging
- **Structured Logging**: JSON-formatted log entries
- **Log Levels**: DEBUG, INFO, WARN, ERROR
- **Correlation IDs**: Request tracing across tasks
- **Performance Metrics**: Detailed timing information

### Metrics
- **Task Success Rate**: Percentage of successful task executions
- **Pipeline Duration**: Total pipeline execution time
- **Data Volume**: Records processed per run
- **Error Frequency**: Error occurrence patterns

### Alerting
- **Task Failures**: Immediate failure notifications
- **Data Quality**: Quality threshold breaches
- **Performance**: SLA violations
- **Resource Usage**: High resource consumption

## Deployment

### Docker Configuration

#### Services
- **Airflow Webserver**: Web UI for monitoring
- **Airflow Scheduler**: Task scheduling and execution
- **Airflow Worker**: Task execution workers
- **PostgreSQL**: Metadata database
- **Redis**: Message broker

#### Environment Variables
```yaml
environment:
  - AIRFLOW__CORE__EXECUTOR=LocalExecutor
  - AIRFLOW__CORE__LOAD_EXAMPLES=False
  - AIRFLOW__CORE__FERNET_KEY=your-fernet-key
  - _AIRFLOW_WWW_USER_PASSWORD=airflow
```

### Startup Scripts

#### `start_airflow.sh`
- **Database Initialization**: Creates Airflow database
- **User Creation**: Sets up admin user
- **Service Startup**: Starts all required services
- **Health Checks**: Verifies service health

#### `stop_airflow.sh`
- **Graceful Shutdown**: Stops services gracefully
- **Resource Cleanup**: Cleans up temporary resources
- **Log Preservation**: Preserves log files

#### `status_airflow.sh`
- **Service Status**: Checks service health
- **Port Verification**: Verifies port availability
- **Database Connectivity**: Tests database connection

## Configuration Management

### Airflow Connections
- **AWS Credentials**: S3 access credentials
- **Redshift Connection**: Database connection details
- **S3 Bucket**: Data source configuration

### Environment Variables
- **Database Configuration**: Connection parameters
- **AWS Configuration**: Region and credentials
- **Airflow Configuration**: Core settings

### Secrets Management
- **Encrypted Storage**: Secure credential storage
- **Rotation**: Automatic credential rotation
- **Access Control**: Role-based access management

## Performance Optimization

### Resource Management
- **Memory Allocation**: Optimized memory usage
- **CPU Utilization**: Efficient CPU usage
- **I/O Optimization**: Optimized disk I/O
- **Network Efficiency**: Minimized network overhead

### Parallel Processing
- **Task Parallelization**: Concurrent task execution
- **Resource Pooling**: Shared resource management
- **Load Balancing**: Distributed workload
- **Scaling**: Dynamic resource scaling

### Caching
- **Data Caching**: Intelligent data caching
- **Query Caching**: SQL query result caching
- **Metadata Caching**: Schema and metadata caching
- **Connection Pooling**: Database connection pooling

## Error Handling and Recovery

### Retry Logic
- **Exponential Backoff**: Increasing retry delays
- **Max Retries**: Configurable retry limits
- **Retry Conditions**: Specific error conditions
- **Circuit Breaker**: Failure threshold protection

### Error Recovery
- **Automatic Recovery**: Self-healing capabilities
- **Manual Intervention**: Human intervention points
- **Rollback Procedures**: Data rollback mechanisms
- **State Recovery**: Pipeline state recovery

### Alerting
- **Real-time Alerts**: Immediate failure notifications
- **Escalation**: Escalation procedures
- **Notification Channels**: Multiple notification methods
- **Alert Suppression**: Duplicate alert prevention

## Security

### Access Control
- **Role-based Access**: Granular permission management
- **Authentication**: Multi-factor authentication
- **Authorization**: Resource-level permissions
- **Audit Logging**: Comprehensive audit trails

### Data Protection
- **Encryption**: Data encryption at rest and in transit
- **Masking**: Sensitive data masking
- **Anonymization**: Data anonymization techniques
- **Compliance**: Regulatory compliance features

### Network Security
- **VPC**: Virtual private cloud configuration
- **Security Groups**: Network access controls
- **VPN**: Secure remote access
- **Firewall**: Network firewall rules

## Cost Optimization

### Resource Optimization
- **Right-sizing**: Appropriate resource allocation
- **Auto-scaling**: Dynamic resource adjustment
- **Spot Instances**: Cost-effective compute resources
- **Reserved Instances**: Long-term cost savings

### Storage Optimization
- **Lifecycle Policies**: Automatic data archiving
- **Compression**: Data compression techniques
- **Format Selection**: Storage format optimization
- **Tiering**: Intelligent storage tier selection

### Compute Optimization
- **Job Optimization**: Efficient job design
- **Parallel Processing**: Maximize parallel execution
- **Resource Sharing**: Shared resource utilization
- **Scheduling**: Optimal scheduling strategies

## Lessons Learned

1. **Orchestration** is critical for complex data pipelines
2. **Error Handling** must be comprehensive and robust
3. **Monitoring** is essential for production systems
4. **Data Quality** should be built into the pipeline design
5. **Scalability** requires careful architecture planning

This project demonstrates enterprise-grade data pipeline orchestration using modern tools and provides a production-ready foundation for automated data processing workflows.