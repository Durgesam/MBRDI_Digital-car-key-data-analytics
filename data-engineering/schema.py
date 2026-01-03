# Databricks notebook source
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, BooleanType, ArrayType

# COMMAND ----------

schema=StructType([StructField("identifier",StringType(),True),
                   StructField("eventts",StringType(),True),
                   StructField("date",StringType(),True),
                   StructField("usecase",StringType(),True),
                   StructField("event_object",
                       StructType([StructField("hu_variant",StringType(),True),
                                  StructField("event_type",StringType(),True),
                                  StructField("device_count",StringType(),True),
                                  StructField("is_owner",StringType(),True),
                                  StructField("country",StringType(),True)])),
                   ])
                   

# COMMAND ----------


