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

# Script generated for node Customer Landing
CustomerLanding_node = glueContext.create_dynamic_frame.from_options(
    format_options={"multiline": False},
    connection_type="s3",
    format="json",
    connection_options={
        "paths": ["s3://stedi-lake-house-seb/customer/landing/"],
        "recurse": True,
    },
    transformation_ctx="CustomerLanding_node",
)

# Script generated for node Filter customers who agreed to share with research
# Only include customers who have agreed to share their data with research
# Check if shareWithResearchAsOfDate exists and is not 0
ShareWithResearch_node = Filter.apply(
    frame=CustomerLanding_node,
    f=lambda row: ("shareWithResearchAsOfDate" in row and row["shareWithResearchAsOfDate"] is not None and row["shareWithResearchAsOfDate"] != 0),
    transformation_ctx="ShareWithResearch_node",
)

# Debug: Print record counts
print("Total customer records:", CustomerLanding_node.count())
print("Filtered customer records:", ShareWithResearch_node.count())

# Check if we have any records to write
if ShareWithResearch_node.count() > 0:
    # Script generated for node Customer Trusted
    # Write the filtered data to the trusted zone in JSON format
    # Note: Dynamic schema updates are configured in Glue Studio interface
    CustomerTrusted_node = glueContext.write_dynamic_frame.from_options(
        frame=ShareWithResearch_node,
        connection_type="s3",
        format="json",
        connection_options={
            "path": "s3://stedi-lake-house-seb/customer/trusted/",
            "partitionKeys": [],
        },
        transformation_ctx="CustomerTrusted_node",
    )
    print("Successfully wrote customer trusted data")
else:
    print("No customer records found that agreed to share with research")

job.commit()
