# Databricks notebook source
import json
from datetime import date 
from datetime import timedelta 
from pyspark.sql.functions import col,lit
from pyspark.sql.types import *
import pyspark.sql.functions as fn
from pyspark.sql.functions import current_timestamp
from pyspark.sql import functions as f
from pyspark.sql.types import StringType
from pyspark.sql.functions import UserDefinedFunction


# COMMAND ----------

# DBTITLE 1,Create Error Delta table function
def create_error_delta_table(df, schema, mode, path):
  df.write \
  .format("delta") \
  .mode("append") \
  .option("mergeSchema","True") \
  .saveAsTable(schema,path=path)

# COMMAND ----------

# DBTITLE 1,error_table_schema
error_table_schema = StructType([
            StructField("date", StringType(), True),
            StructField("hu_variant", StringType(), True),
            StructField("identifier", StringType(), True),
            StructField("country", StringType(), True),
            StructField("device_count", StringType(), True),
            StructField("is_owner", StringType(), True),
            StructField("event_type", StringType(), True),
            StructField("event_ts", StringType(), True),
            StructField("reason_to_drop", StringType(), True),
]) 

# COMMAND ----------

error_table_name = "digitalcarkey.errortable"
error_table_path="dbfs:/mnt/digitalcarkey/errortable"
error_table_mode = "append"

# COMMAND ----------

# DBTITLE 1,filter null data
def clean_null_data(df):
  cleanDf=df.na.drop(subset=["date","identifier","event_type"])
  
  #Saving the data having NULL values for identifier, event_type, date to badDf
  badDf=df.filter((df.identifier.isNull())  | (df.date.isNull()) |(df.event_type.isNull()))

  errorRecordsCount=badDf.count()

  badDf = badDf.withColumn('reason_to_drop', lit("NULL data in any column date,identifier,feature"))

  return cleanDf,badDf,errorRecordsCount

# COMMAND ----------

def remove_duplicates_raw_data(cleanDf,bad_data_Df,errorRecordsCount):
  badDf = cleanDf \
      .groupby(cleanDf.columns) \
      .count() \
      .where('count > 1') \
      .sort('count', ascending=False)
  badDf=badDf.drop("count")
  unique_df = cleanDf.distinct()
  errorRecordsCount=errorRecordsCount+int(badDf.count())  
  badDf = badDf.withColumn('reason_to_drop', lit("Duplicates in raw data"))  
  badDf = bad_data_Df.unionByName(badDf)
  return unique_df,badDf,errorRecordsCount
