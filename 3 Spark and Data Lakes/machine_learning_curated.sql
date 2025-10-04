-- Machine Learning Curated Table for Athena
-- This table contains aggregated data combining Step Trainer readings with Accelerometer data
-- for customers who have agreed to share their data for research purposes

CREATE EXTERNAL TABLE IF NOT EXISTS `stedi`.`machine_learning_curated` (
  `sensorReadingTime` bigint,
  `distanceFromObject` int,
  `serialNumber` string,
  `customerName` string,
  `email` string,
  `birthDay` string,
  `registrationDate` bigint,
  `shareWithResearchAsOfDate` bigint,
  `shareWithPublicAsOfDate` bigint,
  `shareWithFriendsAsOfDate` bigint,
  `avg_x` double,
  `avg_y` double,
  `avg_z` double,
  `accelerometer_reading_count` bigint
)
PARTITIONED BY (
  `year` string,
  `month` string,
  `day` string
)
STORED AS PARQUET
LOCATION 's3://stedi-lake-house-seb/machine_learning_curated/'
TBLPROPERTIES (
  'has_encrypted_data'='false',
  'classification'='json'
);

-- Alternative version if you prefer JSON format:
/*
CREATE EXTERNAL TABLE IF NOT EXISTS `stedi`.`machine_learning_curated` (
  `sensorReadingTime` bigint,
  `distanceFromObject` int,
  `serialNumber` string,
  `customerName` string,
  `email` string,
  `birthDay` string,
  `registrationDate` bigint,
  `shareWithResearchAsOfDate` bigint,
  `shareWithPublicAsOfDate` bigint,
  `shareWithFriendsAsOfDate` bigint,
  `avg_x` double,
  `avg_y` double,
  `avg_z` double,
  `accelerometer_reading_count` bigint
)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
WITH SERDEPROPERTIES (
  'serialization.format' = '1'
) 
LOCATION 's3://stedi-lake-house-seb/machine_learning_curated/'
TBLPROPERTIES ('has_encrypted_data'='false');
*/

-- Table Description:
-- This table contains machine learning ready data that combines:
-- 1. Step Trainer readings (sensorReadingTime, distanceFromObject, serialNumber)
-- 2. Customer information (only for customers who consented to data sharing)
-- 3. Aggregated Accelerometer data (avg_x, avg_y, avg_z, accelerometer_reading_count)
-- 
-- Key Features:
-- - Each row represents a unique Step Trainer reading
-- - Accelerometer data is aggregated (averaged) for the same timestamp
-- - Only includes customers who have shareWithResearchAsOfDate > 0
-- - Perfect for machine learning analysis of human balance patterns
-- - Partitioned by date for better query performance
