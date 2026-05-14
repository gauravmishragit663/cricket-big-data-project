# Databricks notebook source
# DBTITLE 1,import the required library
import requests
import json
from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

# DBTITLE 1,creating the catalog, schema and volume
spark.sql("CREATE CATALOG IF NOT EXISTS workspace")
spark.sql("USE CATALOG workspace")
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.default")
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.default.`cricket_api_project`")

base_path = '/Volumes/workspace/default/cricket_api_project'


# COMMAND ----------

# DBTITLE 1,calling cricket api
API_KEY = 'c59f1d7b-859d-4ac8-ac99-0799b9faaa74'
api_url = f"https://api.cricapi.com/v1/series?apikey=c59f1d7b-859d-4ac8-ac99-0799b9faaa74&offset=0"

response = requests.get(api_url)
response.raise_for_status()

api_data = response.json()
print(api_data.keys())

print(json.dumps(api_data, indent=2)[:2000])

# COMMAND ----------

# DBTITLE 1,SAVE THE RAW API RESPONSE IN VOLUMES
raw_file_path = f'{base_path}/current_matches_raw.json'

with open(raw_file_path, 'w') as file:
    json.dump(api_data, file)

print("RAW API DATA IS SAVE AT THE:", raw_file_path)

# COMMAND ----------

# DBTITLE 1,CREATE BRONZE DATAFRAME
bronze_data = [{
    "source_api": api_url,
    "raw_json": json.dumps(api_data),
    "ingestion_time": None 
}]



bronze_schema = StructType([
    StructField("source_api", StringType(), True),
    StructField("raw_json", StringType(), True),
    StructField("ingestion_time", TimestampType(), True)
    ])


bronze_df = spark.createDataFrame(bronze_data, schema=bronze_schema)\
    .withColumn("ingestion_time", current_timestamp())
display(bronze_df)

# COMMAND ----------

# DBTITLE 1,SAVE THE BRONZE TABLE
bronze_df.write\
    .format('delta')\
    .mode('overwrite')\
    .saveAsTable("workspace.default.cricket_bronze_current_matches")

print("bronze table created successfully")
