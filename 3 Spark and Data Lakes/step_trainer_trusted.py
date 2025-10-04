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

# Script generated for node Step Trainer Landing
StepTrainerLanding_node = glueContext.create_dynamic_frame.from_options(
    format_options={"multiline": False},
    connection_type="s3",
    format="json",
    connection_options={
        "paths": ["s3://stedi-lake-house-seb/step_trainer/landing/"],
        "recurse": True,
    },
    transformation_ctx="StepTrainerLanding_node",
)

# Script generated for node Filter step trainer data for users who agreed to share with research
# Join with customer curated data to only include users who agreed to share with research
CustomerCurated_node = glueContext.create_dynamic_frame.from_options(
    format_options={"multiline": False},
    connection_type="s3",
    format="json",
    connection_options={
        "paths": ["s3://stedi-lake-house-seb/customer/curated/"],
        "recurse": True,
    },
    transformation_ctx="CustomerCurated_node",
)

# Join step trainer data with customer curated data
# This ensures we only process step trainer data for customers who agreed to share with research
StepTrainerTrusted_node = Join.apply(
    frame1=StepTrainerLanding_node,
    frame2=CustomerCurated_node,
    keys1=["serialNumber"],
    keys2=["serialNumber"],
    transformation_ctx="StepTrainerTrusted_node",
)

# Script generated for node Step Trainer Trusted
# Write the filtered data to the trusted zone in JSON format
# Note: Dynamic schema updates are configured in Glue Studio interface
StepTrainerTrustedOutput_node = glueContext.write_dynamic_frame.from_options(
    frame=StepTrainerTrusted_node,
    connection_type="s3",
    format="json",
    connection_options={
        "path": "s3://stedi-lake-house-seb/step_trainer/trusted/",
        "partitionKeys": [],
    },
    transformation_ctx="StepTrainerTrustedOutput_node",
)

job.commit()
