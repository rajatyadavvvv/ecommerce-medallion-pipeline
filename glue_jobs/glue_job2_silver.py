# =====================================================
# GLUE JOB 2 - SILVER LAYER
# Purpose:
# Read raw Bronze data from S3
# Clean the data
# Remove duplicates
# Remove null records
# Store clean data as Iceberg tables in Silver Layer
# =====================================================

# =====================================================
# STEP 1: IMPORT REQUIRED LIBRARIES
# =====================================================

import sys

# Used to get Glue job parameters
from awsglue.utils import getResolvedOptions

# Starts Spark engine
from pyspark.context import SparkContext

# Glue wrapper around Spark
from awsglue.context import GlueContext

# Used for Glue job management
from awsglue.job import Job

# Data cleaning functions
from pyspark.sql.functions import col, trim


# =====================================================
# STEP 2: INITIALIZE GLUE JOB
# =====================================================

# Read JOB_NAME passed by AWS Glue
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
# STEP 3: DEFINE S3 PATHS
# =====================================================

# Bronze Layer Path (Raw Data)
BRONZE_PATH = "s3://ecommerce-data-lake-ry/bronze"

# Silver Layer Path (Clean Data)
SILVER_PATH = "s3://ecommerce-data-lake-ry/silver"


# =====================================================
# STEP 4: CONFIGURE APACHE ICEBERG
# =====================================================

# Register Iceberg Catalog
spark.conf.set(
    "spark.sql.catalog.glue_catalog",
    "org.apache.iceberg.spark.SparkCatalog"
)

# Use AWS Glue Catalog for metadata storage
spark.conf.set(
    "spark.sql.catalog.glue_catalog.catalog-impl",
    "org.apache.iceberg.aws.glue.GlueCatalog"
)

# Set warehouse location in S3
spark.conf.set(
    "spark.sql.catalog.glue_catalog.warehouse",
    SILVER_PATH
)

# Use S3 as Iceberg storage layer
spark.conf.set(
    "spark.sql.catalog.glue_catalog.io-impl",
    "org.apache.iceberg.aws.s3.S3FileIO"
)


# =====================================================
# STEP 5: VERIFY ICEBERG CONFIGURATION
# =====================================================

print("DEBUG glue_catalog config check:")

print(
    "catalog class =",
    spark.conf.get(
        "spark.sql.catalog.glue_catalog",
        "NOT SET"
    )
)

print(
    "catalog-impl =",
    spark.conf.get(
        "spark.sql.catalog.glue_catalog.catalog-impl",
        "NOT SET"
    )
)

print(
    "warehouse =",
    spark.conf.get(
        "spark.sql.catalog.glue_catalog.warehouse",
        "NOT SET"
    )
)

# These logs appear in CloudWatch
# Helps verify Iceberg configuration


# =====================================================
# STEP 6: CREATE GLUE DATABASE
# =====================================================

import boto3

# Create Glue client
glue_client = boto3.client(
    "glue",
    region_name="ap-southeast-2"
)

try:

    # Create database called silver_db
    glue_client.create_database(
        DatabaseInput={
            "Name": "silver_db",
            "LocationUri": SILVER_PATH
        }
    )

    print("Created silver_db database")

except glue_client.exceptions.AlreadyExistsException:

    # Ignore if database already exists
    print("silver_db already exists, continuing")


# =====================================================
# STEP 7: COMMON FUNCTION
# Used for writing cleaned data
# =====================================================

def clean_and_write(df, table_name):

    # Create temporary SQL view
    df.createOrReplaceTempView("temp_view")

    # Remove existing table if present
    spark.sql(
        f"""
        DROP TABLE IF EXISTS
        glue_catalog.silver_db.{table_name}
        """
    )

    # Create Iceberg table
    spark.sql(
        f"""
        CREATE TABLE
        glue_catalog.silver_db.{table_name}

        USING iceberg

        LOCATION
        '{SILVER_PATH}/{table_name}'

        AS

        SELECT *
        FROM temp_view
        """
    )

    print(
        f"Wrote {table_name} to Silver Layer as Iceberg Table"
    )


# =====================================================
# PRODUCTS TABLE PROCESSING
# =====================================================

# Read Bronze Products Data
products = spark.read.parquet(
    f"{BRONZE_PATH}/products/"
)

# Data Cleaning
products_clean = (

    products

    # Remove duplicate products
    .dropDuplicates(["product_id"])

    # Remove extra spaces from product name
    .withColumn(
        "product_name",
        trim(col("product_name"))
    )

    # Remove extra spaces from category
    .withColumn(
        "category",
        trim(col("category"))
    )

    # Remove records with null product_id
    .filter(
        col("product_id").isNotNull()
    )

    # Remove Bronze metadata column
    .drop("ingestion_date")
)

# Write to Silver Layer
clean_and_write(
    products_clean,
    "products"
)


# =====================================================
# CUSTOMERS TABLE PROCESSING
# =====================================================

customers = spark.read.parquet(
    f"{BRONZE_PATH}/customers/"
)

customers_clean = (

    customers

    # Remove duplicate customers
    .dropDuplicates(["customer_id"])

    # Remove spaces from email
    .withColumn(
        "email",
        trim(col("email"))
    )

    # Remove null customer ids
    .filter(
        col("customer_id").isNotNull()
    )

    # Remove metadata column
    .drop("ingestion_date")
)

clean_and_write(
    customers_clean,
    "customers"
)


# =====================================================
# ORDERS TABLE PROCESSING
# =====================================================

orders = spark.read.parquet(
    f"{BRONZE_PATH}/orders/"
)

orders_clean = (

    orders

    # Remove duplicate orders
    .dropDuplicates(["order_id"])

    # Remove null order ids
    .filter(
        col("order_id").isNotNull()
    )

    # Remove metadata column
    .drop("ingestion_date")
)

clean_and_write(
    orders_clean,
    "orders"
)


# =====================================================
# ORDER ITEMS TABLE PROCESSING
# =====================================================

order_items = spark.read.parquet(
    f"{BRONZE_PATH}/order_items/"
)

order_items_clean = (

    order_items

    # Remove duplicate items
    .dropDuplicates(["item_id"])

    # Remove null item ids
    .filter(
        col("item_id").isNotNull()
    )

    # Remove metadata column
    .drop("ingestion_date")
)

clean_and_write(
    order_items_clean,
    "order_items"
)


# =====================================================
# STEP 8: COMMIT JOB
# =====================================================

# Mark Glue Job as successful
job.commit()