# Databricks notebook source
from datetime import date 
from datetime import timedelta 
from pyspark.sql.functions import row_number,col,when, lit, concat, rand
from pyspark.sql.functions import to_json,col,collect_list
from pyspark.sql.window import Window
from cca_utils import common_helper as h
import pyspark.sql.types as T
import pyspark.sql.functions as f
from pyspark.sql.types import FloatType
from pyspark.sql.functions import udf, struct, abs

# COMMAND ----------

def userInfo(df):

    ## Number of users who have paired digital car key app with vehicle
    paired_track_key = df.filter((col("event_type") == "trackkey") & (col('is_owner') == "True")).groupBy("date","identifier","hu_variant","country").count()
    paired_track_key = paired_track_key.withColumnRenamed('count','paired_track_key_count')

    ## Number of users who have shared digital car key app with vehicle
    shared_track_key = df.filter((col("event_type") == "trackkey") & (col('is_owner') == "False")).groupBy("date","identifier","hu_variant","country").count()
    shared_track_key = shared_track_key.withColumnRenamed('count','shared_track_key_count')

    ## Number of key deletions executed by owner
    paired_revoke_key = df.filter((col("event_type") == "manage key") & (col('is_owner') == "True")).groupBy("date","identifier","hu_variant","country").agg(sum('device_count').alias('paired_revoke_key_count'))

    ## Number of key deletions executed by friends
    shared_revoke_key = df.filter((col("event_type") == "manage key") & (col('is_owner') == "False")).groupBy("date","identifier","hu_variant","country").agg(sum('device_count').alias('shared_revoke_key_count'))

    ## Notification to owner when friend deletes the key
    shared_revoke_key_notification = df.filter(col("event_type") == "managekey-notification").groupBy("date","identifier","hu_variant","country").count()
    shared_revoke_key_notification = shared_revoke_key_notification.withColumnRenamed('count','shared_revoke_key_notification_count')


    user_info = paired_track_key.join(shared_track_key,["date","identifier","hu_variant","country"],how="outer")
    user_info = user_info.join(paired_revoke_key,["date","identifier","hu_variant","country"],how="outer")
    user_info = user_info.join(shared_revoke_key,["date","identifier","hu_variant","country"],how="outer")
    user_info = user_info.join(shared_revoke_key_notification,["date","identifier","hu_variant","country"],how="outer")

    user_info = user_info.na.fill(0)
    
    return user_info
	

# COMMAND ----------

def usageInfo(df):
    output_df= df.select("date","is_owner","device_count","event_ts","event_type","hu_variant","country_code","country","region_name")
    return output_df
    

