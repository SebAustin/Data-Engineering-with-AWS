import sys
from awsglue.transforms import *
from awsglue.transforms import Join
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
import re

args = getResolvedOptions(sys.argv, ["JOB_NAME"])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

# Script generated for node Customer Trusted
CustomerTrusted_node = glueContext.create_dynamic_frame.from_options(
    format_options={"multiline": False},
    connection_type="s3",
    format="json",
    connection_options={
        "paths": ["s3://stedi-lake-house-seb/customer/trusted/"],
        "recurse": True,
    },
    transformation_ctx="CustomerTrusted_node",
)

# Script generated for node Accelerometer Landing
AccelerometerLanding_node = glueContext.create_dynamic_frame.from_options(
    format_options={"multiline": False},
    connection_type="s3",
    format="json",
    connection_options={
        "paths": ["s3://stedi-lake-house-seb/accelerometer/landing/"],
        "recurse": True,
    },
    transformation_ctx="AccelerometerLanding_node",
)

# Script generated for node Join Customer and Accelerometer data
# Join customer trusted data with accelerometer landing data by email
# This creates a curated dataset that combines customer information with their accelerometer readings
CustomerAccelerometerJoined_node = Join.apply(
    frame1=CustomerTrusted_node,
    frame2=AccelerometerLanding_node,
    keys1=["email"],
    keys2=["user"],
    transformation_ctx="CustomerAccelerometerJoined_node",
)

# Script generated for node Customer Curated
# Copy joined data to curated zone for analytics
# This is the final processed data ready for business intelligence and analytics
# Note: Dynamic schema updates are configured in Glue Studio interface
CustomerCurated_node = glueContext.write_dynamic_frame.from_options(
    frame=CustomerAccelerometerJoined_node,
    connection_type="s3",
    format="json",
    connection_options={
        "path": "s3://stedi-lake-house-seb/customer/curated/",
        "partitionKeys": [],
    },
    transformation_ctx="CustomerCurated_node",
)

job.commit()
