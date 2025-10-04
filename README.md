# Data Engineering with AWS

A comprehensive collection of data engineering projects demonstrating modern data processing techniques using AWS cloud services. This repository contains four distinct projects that showcase different aspects of data engineering, from data modeling to automated pipeline orchestration.

## 🏗️ Project Overview

This repository contains four progressive data engineering projects:

1. **[Data Modeling with Apache Cassandra](1%20Data%20Modeling/)** - NoSQL database design and ETL
2. **[Data Warehouse with Amazon Redshift](2%20Data%20Warehouse/)** - Cloud data warehouse implementation
3. **[Spark and Data Lakes with AWS Glue](3%20Spark%20and%20Data%20Lakes/)** - Big data processing and data lake architecture
4. **[Automate Data Pipelines with Apache Airflow](4%20Automate%20Data%20Pipelines/)** - Workflow orchestration and automation

## 🎯 Learning Objectives

Through these projects, you will learn:

- **Data Modeling**: Design efficient database schemas for different use cases
- **ETL/ELT Pipelines**: Build robust data processing workflows
- **Cloud Data Warehousing**: Implement scalable data warehouse solutions
- **Big Data Processing**: Handle large-scale data with Apache Spark
- **Data Lake Architecture**: Design modern data lake solutions
- **Pipeline Orchestration**: Automate complex data workflows
- **Data Quality**: Implement comprehensive data validation
- **Monitoring & Observability**: Build production-ready monitoring systems

## 📊 Project Details

### 1. Data Modeling with Apache Cassandra
**Technology Stack**: Apache Cassandra, Python, Pandas
**Focus**: NoSQL database design, query optimization, data modeling patterns

**Key Features**:
- ETL pipeline for music streaming data
- Query-driven database design
- Three optimized Cassandra tables
- Data quality validation
- Performance optimization

**Data Source**: 30 CSV files with 6,821 music streaming events

### 2. Data Warehouse with Amazon Redshift
**Technology Stack**: Amazon Redshift, Python, PostgreSQL, S3
**Focus**: Cloud data warehousing, star schema design, ETL optimization

**Key Features**:
- Star schema implementation
- S3 to Redshift data loading
- Comprehensive data quality checks
- Analytical query optimization
- Performance monitoring

**Data Source**: S3 buckets with log data and song metadata

### 3. Spark and Data Lakes with AWS Glue
**Technology Stack**: AWS Glue, Apache Spark, S3, Python
**Focus**: Big data processing, data lake architecture, privacy compliance

**Key Features**:
- Medallion architecture (Bronze/Silver/Gold)
- Privacy-compliant data processing
- IoT sensor data processing
- Machine learning dataset creation
- Cost optimization strategies

**Data Source**: IoT sensor data from fitness devices

### 4. Automate Data Pipelines with Apache Airflow
**Technology Stack**: Apache Airflow, Docker, PostgreSQL, Redshift
**Focus**: Workflow orchestration, automation, monitoring, production deployment

**Key Features**:
- Custom Airflow operators
- Comprehensive error handling
- Data quality validation
- Docker containerization
- Production monitoring

**Data Source**: Music streaming analytics data

## 🚀 Quick Start

### Prerequisites
- Python 3.7+
- Docker and Docker Compose
- AWS Account (for cloud projects)
- Apache Cassandra (for Project 1)

### Installation
```bash
# Clone the repository
git clone https://github.com/yourusername/Data-Engineering-with-AWS.git
cd Data-Engineering-with-AWS

# Install dependencies for each project
cd "1 Data Modeling"
pip install -r requirements.txt

cd "../2 Data Warehouse"
pip install -r requirements.txt

cd "../4 Automate Data Pipelines"
docker-compose up -d
```

### Running the Projects

#### Project 1: Data Modeling
```bash
cd "1 Data Modeling"
jupyter notebook Project_1B_ Project_Template.ipynb
```

#### Project 2: Data Warehouse
```bash
cd "2 Data Warehouse"
# Configure dwh.cfg with your Redshift credentials
python create_tables.py
python etl.py
```

#### Project 3: Spark and Data Lakes
```bash
# Deploy Glue jobs in AWS Glue console
# Configure S3 buckets and IAM roles
# Run jobs through Glue Studio
```

#### Project 4: Automate Data Pipelines
```bash
cd "4 Automate Data Pipelines"
./start_airflow.sh
# Access Airflow UI at http://localhost:8080
# Username: airflow, Password: airflow
```

## 📁 Repository Structure

```
Data-Engineering-with-AWS/
├── 1 Data Modeling/                 # NoSQL data modeling project
│   ├── event_data/                 # Raw event data files
│   ├── event_datafile_new.csv      # Processed data
│   ├── Project_1B_ Project_Template.ipynb
│   └── README.md
├── 2 Data Warehouse/               # Cloud data warehouse project
│   ├── create_tables.py           # Schema creation
│   ├── etl.py                     # ETL pipeline
│   ├── sql_queries.py             # SQL definitions
│   ├── dwh.cfg                    # Configuration
│   └── README.md
├── 3 Spark and Data Lakes/         # Big data processing project
│   ├── customer_landing_to_trusted.py
│   ├── accelerometer_landing_to_trusted.py
│   ├── step_trainer_trusted.py
│   ├── customer_trusted_to_curated.py
│   ├── machine_learning_curated.py
│   └── README.md
├── 4 Automate Data Pipelines/      # Pipeline orchestration project
│   ├── dags/                      # Airflow DAGs
│   ├── plugins/                   # Custom operators
│   ├── docker-compose.yaml        # Docker configuration
│   ├── start_airflow.sh          # Startup script
│   └── README.md
└── README.md                      # This file
```

## 🔧 Technology Stack

### Core Technologies
- **Python**: Primary programming language
- **SQL**: Database query language
- **Docker**: Containerization
- **Git**: Version control

### Databases
- **Apache Cassandra**: NoSQL database
- **Amazon Redshift**: Cloud data warehouse
- **PostgreSQL**: Metadata database

### Big Data
- **Apache Spark**: Big data processing
- **AWS Glue**: Serverless ETL service
- **S3**: Object storage

### Orchestration
- **Apache Airflow**: Workflow orchestration
- **Docker Compose**: Multi-container orchestration

### Cloud Services
- **AWS S3**: Object storage
- **AWS Glue**: ETL service
- **AWS Redshift**: Data warehouse
- **AWS IAM**: Identity and access management

## 📈 Data Flow

```mermaid
graph TD
    A[Raw Data Sources] --> B[Data Ingestion]
    B --> C[Data Processing]
    C --> D[Data Storage]
    D --> E[Data Analytics]
    E --> F[Business Intelligence]
    
    A1[CSV Files] --> A
    A2[S3 Buckets] --> A
    A3[IoT Sensors] --> A
    
    B1[ETL Pipelines] --> B
    B2[Data Validation] --> B
    
    C1[Apache Spark] --> C
    C2[SQL Transformations] --> C
    C3[Data Quality Checks] --> C
    
    D1[Cassandra] --> D
    D2[Redshift] --> D
    D3[S3 Data Lake] --> D
    
    E1[Analytical Queries] --> E
    E2[Machine Learning] --> E
    E3[Real-time Analytics] --> E
```

## 🎓 Learning Path

### Beginner Level
1. **Start with Project 1**: Learn data modeling fundamentals
2. **Understand ETL concepts**: Data extraction, transformation, loading
3. **Practice SQL**: Database querying and optimization

### Intermediate Level
1. **Move to Project 2**: Cloud data warehousing concepts
2. **Learn star schema design**: Dimensional modeling
3. **Understand cloud services**: AWS Redshift and S3

### Advanced Level
1. **Tackle Project 3**: Big data processing with Spark
2. **Learn data lake architecture**: Medallion architecture
3. **Understand privacy compliance**: GDPR and data governance

### Expert Level
1. **Complete Project 4**: Production pipeline orchestration
2. **Learn monitoring and observability**: Production systems
3. **Understand scalability**: Performance optimization

## 🔍 Key Concepts Covered

### Data Engineering Fundamentals
- **ETL vs ELT**: Data processing patterns
- **Data Modeling**: Relational and NoSQL design
- **Data Quality**: Validation and monitoring
- **Data Governance**: Privacy and compliance

### Cloud Data Architecture
- **Data Warehouses**: Centralized analytics
- **Data Lakes**: Flexible data storage
- **Data Marts**: Departmental analytics
- **Data Mesh**: Decentralized data architecture

### Big Data Processing
- **Batch Processing**: Large-scale data processing
- **Stream Processing**: Real-time data processing
- **Lambda Architecture**: Hybrid processing model
- **Kappa Architecture**: Stream-only processing

### Pipeline Orchestration
- **Workflow Management**: Task scheduling and execution
- **Error Handling**: Retry logic and failure recovery
- **Monitoring**: Observability and alerting
- **Scalability**: Horizontal and vertical scaling

## 🛠️ Best Practices

### Code Quality
- **Modular Design**: Reusable components
- **Error Handling**: Comprehensive exception handling
- **Logging**: Structured logging and monitoring
- **Documentation**: Clear and comprehensive documentation

### Data Quality
- **Validation**: Data quality checks at every stage
- **Monitoring**: Continuous quality monitoring
- **Alerting**: Proactive issue detection
- **Governance**: Data lineage and compliance

### Performance
- **Optimization**: Query and pipeline optimization
- **Caching**: Intelligent data caching
- **Partitioning**: Data partitioning strategies
- **Scaling**: Horizontal and vertical scaling

### Security
- **Access Control**: Role-based access management
- **Encryption**: Data encryption at rest and in transit
- **Auditing**: Comprehensive audit trails
- **Compliance**: Regulatory compliance features

## 📚 Additional Resources

### Documentation
- [Apache Cassandra Documentation](https://cassandra.apache.org/doc/)
- [Amazon Redshift Documentation](https://docs.aws.amazon.com/redshift/)
- [Apache Spark Documentation](https://spark.apache.org/docs/)
- [Apache Airflow Documentation](https://airflow.apache.org/docs/)

### Learning Materials
- [AWS Data Engineering Learning Path](https://aws.amazon.com/training/learning-paths/data-engineering/)
- [Apache Spark Learning Resources](https://spark.apache.org/learn.html)
- [Data Engineering Best Practices](https://www.oreilly.com/library/view/fundamentals-of-data/9781098108298/)

### Community
- [Apache Airflow Slack](https://apache-airflow.slack.com/)
- [Apache Spark Community](https://spark.apache.org/community.html)
- [AWS Data Engineering Community](https://aws.amazon.com/community/topics/data-analytics/)

## 🤝 Contributing

Contributions are welcome! Please feel free to submit a Pull Request. For major changes, please open an issue first to discuss what you would like to change.

### Contribution Guidelines
1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests if applicable
5. Submit a pull request

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 🙏 Acknowledgments

- **Udacity**: For providing the project templates and learning materials
- **Apache Software Foundation**: For the excellent open-source tools
- **AWS**: For the comprehensive cloud services
- **Data Engineering Community**: For the knowledge sharing and best practices

## 📞 Support

If you have any questions or need help with any of the projects, please:

1. Check the project-specific README files
2. Review the documentation
3. Open an issue on GitHub
4. Join the community discussions

---

**Happy Data Engineering! 🚀**

*This repository demonstrates modern data engineering practices using cloud technologies and provides a solid foundation for building production-ready data systems.*
