import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame
from pyspark.context import SparkContext
from pyspark.sql.functions import col

args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Read directly from S3 (INPUT PATH)
input_path = "s3://commodity-stock-wheat/raw-data/"

datasource = glueContext.create_dynamic_frame.from_options(
    connection_type="s3",
    connection_options={"paths": [input_path]},
    format="csv",
    format_options={"withHeader": True}
)

df = datasource.toDF()

# Data Cleaning
df = df.dropna()

# Convert numeric columns (important)
df = df.withColumn("Total_stock", col("Total_stock").cast("double"))
df = df.withColumn("Stock", col("Stock").cast("double"))

# Convert back to DynamicFrame
output_dynamic_frame = DynamicFrame.fromDF(df, glueContext, "output_dynamic_frame")

# Write to S3 (OUTPUT PATH)
output_path = "s3://commodity-stock-wheat/output/"

glueContext.write_dynamic_frame.from_options(
    frame=output_dynamic_frame,
    connection_type="s3",
    connection_options={"path": output_path},
    format="csv",
    format_options={"withHeader": True}
)

job.commit()