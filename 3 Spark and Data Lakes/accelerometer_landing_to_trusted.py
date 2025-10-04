import sys
from awsglue.transforms import *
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

# Script generated for node Filter accelerometer data for users who agreed to share with research
# Join with customer trusted data to only include users who agreed to share with research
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

# Join accelerometer data with customer trusted data
# This ensures we only process accelerometer data for customers who agreed to share with research
AccelerometerTrusted_node = Join.apply(
    frame1=AccelerometerLanding_node,
    frame2=CustomerTrusted_node,
    keys1=["user"],
    keys2=["email"],
    transformation_ctx="AccelerometerTrusted_node",
)

# Script generated for node Accelerometer Trusted
# Write the filtered data to the trusted zone in JSON format
# Note: Dynamic schema updates are configured in Glue Studio interface
AccelerometerTrustedOutput_node = glueContext.write_dynamic_frame.from_options(
    frame=AccelerometerTrusted_node,
    connection_type="s3",
    format="json",
    connection_options={
        "path": "s3://stedi-lake-house-seb/accelerometer/trusted/",
        "partitionKeys": [],
    },
    transformation_ctx="AccelerometerTrustedOutput_node",
)

job.commit()
