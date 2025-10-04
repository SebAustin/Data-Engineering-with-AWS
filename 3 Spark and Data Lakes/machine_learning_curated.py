import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.transforms import Join

args = getResolvedOptions(sys.argv, ["JOB_NAME"])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

# Script generated for node Accelerometer Trusted
AccelerometerTrusted_node = glueContext.create_dynamic_frame.from_options(
    format_options={"multiline": False},
    connection_type="s3",
    format="json",
    connection_options={
        "paths": ["s3://stedi-lake-house-seb/accelerometer/trusted/"],
        "recurse": True,
    },
    transformation_ctx="AccelerometerTrusted_node",
)

# Script generated for node Step Trainer Trusted
StepTrainerTrusted_node = glueContext.create_dynamic_frame.from_options(
    format_options={"multiline": False},
    connection_type="s3",
    format="json",
    connection_options={
        "paths": ["s3://stedi-lake-house-seb/step_trainer/trusted/"],
        "recurse": True,
    },
    transformation_ctx="StepTrainerTrusted_node",
)

# Script generated for node Join Accelerometer and Step Trainer data
# Join accelerometer trusted data with step trainer trusted data by timestamp
# This creates the machine learning dataset for training models
MachineLearningCurated_node = Join.apply(
    frame1=AccelerometerTrusted_node,
    frame2=StepTrainerTrusted_node,
    keys1=["timestamp"],
    keys2=["sensorReadingTime"],
    transformation_ctx="MachineLearningCurated_node",
)

# Script generated for node Machine Learning Curated
# Write the joined data to curated zone for machine learning
# This is the final dataset ready for ML model training
MachineLearningCuratedOutput_node = glueContext.write_dynamic_frame.from_options(
    frame=MachineLearningCurated_node,
    connection_type="s3",
    format="json",
    connection_options={
        "path": "s3://stedi-lake-house-seb/machine_learning_curated/",
        "partitionKeys": [],
    },
    transformation_ctx="MachineLearningCuratedOutput_node",
)

job.commit()