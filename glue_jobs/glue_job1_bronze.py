# =====================================================
# GLUE JOB 1 - BRONZE LAYER
#
# Purpose:
# Extract data from PostgreSQL RDS
# Store raw data in S3 Bronze Layer
# Add ingestion metadata
# Save data as Parquet files
# Partition data by ingestion date
# =====================================================

# =====================================================
# STEP 1: IMPORT REQUIRED LIBRARIES
# =====================================================

import sys
import json
import boto3
from datetime import datetime

# AWS Glue utilities
from awsglue.utils import getResolvedOptions

# Spark Context
from pyspark.context import SparkContext

# Glue Context
from awsglue.context import GlueContext

# Glue Job
from awsglue.job import Job


# =====================================================
# STEP 2: INITIALIZE GLUE JOB
# =====================================================

# Read JOB_NAME parameter passed by AWS Glue
args = getResolvedOptions(sys.argv, ['JOB_NAME'])

# Create Spark Context
sc = SparkContext()

# Create Glue Context
glueContext = GlueContext(sc)

# Create Spark Session
spark = glueContext.spark_session

# Initialize Glue Job
job = Job(glueContext)
job.init(args['JOB_NAME'], args)


# =====================================================
# STEP 3: DEFINE CONFIGURATION VARIABLES
# =====================================================

# AWS Secrets Manager Secret Name
SECRET_NAME = "ecommerce-rds-secret"

# AWS Region
REGION = "ap-southeast-2"

# S3 Data Lake Bucket
BUCKET = "ecommerce-data-lake-ry"

# Bronze Layer S3 Path
BRONZE_PATH = f"s3://{BUCKET}/bronze"

# PostgreSQL JDBC Driver Location
JDBC_JAR = f"s3://{BUCKET}/scripts/postgresql-42.7.3.jar"

# List of Source Tables to Extract
TABLES = [
    "products",
    "customers",
    "orders",
    "order_items"
]

# Generate Current Date
# Example: 2026-06-22
INGESTION_DATE = datetime.now().strftime("%Y-%m-%d")


# =====================================================
# STEP 4: RETRIEVE DATABASE CREDENTIALS
# FROM AWS SECRETS MANAGER
# =====================================================

# Create Secrets Manager Client
sm = boto3.client(
    "secretsmanager",
    region_name=REGION
)

# Retrieve Secret and Convert JSON to Dictionary
secret = json.loads(
    sm.get_secret_value(
        SecretId=SECRET_NAME
    )["SecretString"]
)

# Build PostgreSQL JDBC Connection URL
JDBC_URL = (
    f"jdbc:postgresql://"
    f"{secret['host']}:"
    f"{secret['port']}/"
    f"{secret['dbname']}"
)

# Database Username
DB_USER = secret["username"]

# Database Password
DB_PASS = secret["password"]

# Print Information to CloudWatch Logs
print(f"Retrieved credentials for host: {secret['host']}")
print(f"Ingestion Date: {INGESTION_DATE}")


# =====================================================
# STEP 5: READ DATA FROM RDS
# =====================================================

for table in TABLES:

    print(f"\nReading table: {table}")

    # =================================================
    # READ TABLE FROM POSTGRESQL USING JDBC
    # =================================================

    df = (
        spark.read
        .format("jdbc")

        # PostgreSQL Connection URL
        .option("url", JDBC_URL)

        # Table Name
        .option("dbtable", table)

        # Database Username
        .option("user", DB_USER)

        # Database Password
        .option("password", DB_PASS)

        # PostgreSQL JDBC Driver
        .option(
            "driver",
            "org.postgresql.Driver"
        )

        .load()
    )

    # Count Records
    row_count = df.count()

    print(f"Rows Read: {row_count}")

    # =================================================
    # ADD INGESTION METADATA
    # =================================================

    from pyspark.sql.functions import (
        lit,
        current_timestamp
    )

    # Add Ingestion Date Column
    # Example: 2026-06-22
    df = df.withColumn(
        "ingestion_date",
        lit(INGESTION_DATE)
    )

    # Add Ingestion Timestamp Column
    # Example: 2026-06-22 10:15:30
    df = df.withColumn(
        "ingestion_timestamp",
        current_timestamp()
    )

    # =================================================
    # WRITE DATA TO BRONZE LAYER
    # =================================================

    output_path = f"{BRONZE_PATH}/{table}"

    (
        df.write

        # Replace Existing Data
        .mode("overwrite")

        # Partition Data By Ingestion Date
        .partitionBy("ingestion_date")

        # Save as Parquet Format
        .parquet(output_path)
    )

    print(
        f"Written to: "
        f"{output_path}/ingestion_date={INGESTION_DATE}/"
    )


# =====================================================
# STEP 6: JOB COMPLETION
# =====================================================

print(
    "\nGlue Job 1 Complete - "
    "All Tables Written To Bronze Layer"
)

# Mark Job As Successful
job.commit()