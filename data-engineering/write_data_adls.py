# Databricks notebook source
# DBTITLE 0,Importing required
from datetime import date 
from datetime import timedelta 
import datetime
from pyspark.sql.functions import current_timestamp
from pyspark.sql.functions import row_number,col,when, lit, concat, rand, element_at, explode
from pyspark.sql.window import Window
from cca_utils import common_helper as h
from cca_utils.filter_testvin import filter_test_vins
import pyspark.sql.types as T
import pyspark.sql.functions as f
import pyspark.sql.functions as fn
from pyspark.sql.types import FloatType, StructType,ArrayType, DoubleType, LongType
from pyspark.sql.functions import udf, struct, abs
from pyspark.sql.functions import countDistinct
from cca_utils import dataengineering_helper as de
import pyspark.sql.functions as fn
todays_date = date.today()
previous_date = date.today() - timedelta(days = 1)


# COMMAND ----------

# DBTITLE 1,Create Database if not exists
# MAGIC %sql
# MAGIC CREATE DATABASE IF NOT EXISTS digitalcarkey;

# COMMAND ----------

# DBTITLE 1,Reading data from files
# MAGIC %run "./read_data_adls"

# COMMAND ----------

# DBTITLE 1,Running the notebook with schema
# MAGIC %run "./schema"

# COMMAND ----------

# DBTITLE 1,Running notebook with user and usage function
# MAGIC %run "./user_usage_info"

# COMMAND ----------

# DBTITLE 1,Running notebook with quality framework 
# MAGIC %run "./quality_check_notebook"

# COMMAND ----------

# DBTITLE 1,Create Delta Table Function
def create_delta_table(df, schema, mode, path, max_date, min_date):
  df.write \
  .format("delta") \
  .mode("overwrite") \
  .option("mergeSchema","True") \
  .option("replaceWhere", "date >= '"+min_date+"' AND date <= '"+max_date+"'") \
  .partitionBy("date")  \
  .saveAsTable(schema,path=path)
  spark.sql('OPTIMIZE ' + schema)

# COMMAND ----------

# DBTITLE 1,Main Function 
if __name__ == "__main__":
  global_temp_db = spark.conf.get("spark.sql.globalTempDatabase")
  data = spark.table(global_temp_db + "." + "digitalcarkey")
  jsonRdd = data.select(data.Body.cast("string")).rdd.map(lambda x: x[0])
  rawDf = spark.read.json(jsonRdd,schema=schema)
  rawDf = rawDf.filter(rawDf.date <  date.today())
  lastday = datelist[-1].replace('/','-')
  rawDf = rawDf.filter(rawDf.date >=  lastday)
  rawDf = rawDf.withColumn('hu_variant',when(rawDf.event_object.hu_variant=="",'all').otherwise(rawDf.event_object.hu_variant))
  rawDf = rawDf.withColumn('event_type',rawDf.event_object.event_type)
  rawDf = rawDf.withColumn('device_count',rawDf.event_object.device_count)
  rawDf = rawDf.withColumn('is_owner',rawDf.event_object.is_owner)
  rawDf = rawDf.withColumn('country',rawDf.event_object.country)
  rawDf = rawDf.withColumnRenamed('eventts','event_ts')
  rawDf = rawDf.select('country','date','identifier','device_count','is_owner','country','event_type','hu_variant','event_ts')
  rawEventCountDF= rawDf.select('date','event_type').filter(rawDf.date.isNotNull())
  h.raw_data_counts_perservice(rawEventCountDF,"digitalcarkey","event_type","event_source")

  # drop_cols_list=['country','hu_variant']
  # rawDf = de.integrate_dva_vehicledata(rawDf,drop_cols_list)
  # rawDf = de.mask_low_sales_countries(rawDf)
  
  #Exiting notebook if no data
  if rawDf.rdd.isEmpty() == True:
    badDf=[(None,None,None,None,None,None,None,None,"Data not available")]
    badDf=spark.createDataFrame(badDf, schema=error_table_schema)
    create_error_delta_table(badDf, error_table_name, error_table_mode, error_table_path)
    raise Exception("No data for Digital Car Key")
  
  #Using quality framework to filter clean and bad data
  cleanDf,bad_data_Df,errorRecordsCount = clean_null_data(rawDf)
  cleanDf,bad_data_Df,errorRecordsCount = remove_duplicates_raw_data(cleanDf,bad_data_Df,errorRecordsCount)
  
  usageInfoDf = usageInfo(cleanDf)
  userInfoDf = userInfo(cleanDf)
  
  errorRecordsCount = bad_data_Df.count()
  if errorRecordsCount>0:
    print("No of records filtered due to various conditions:",errorRecordsCount)
    create_error_delta_table(bad_data_Df, error_table_name, error_table_mode, error_table_path)
    

# COMMAND ----------

# DBTITLE 1,Creation of log table
# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS digitalcarkey.nodatalog(Date date, log_message string);

# COMMAND ----------

# DBTITLE 1,write usage data to delta table
if usageInfoDf.rdd.isEmpty() != True:
  max_date = usageInfoDf.select("date").rdd.max()[0]
  min_date = usageInfoDf.select("date").rdd.min()[0]
  usageInfoDfSchema = "digitalcarkey.digitalcarkeyusageinfo"
  usageInfoDfPath = "dbfs:/mnt/digitalcarkey/digitalcarkeyusageinfo"
  mode = "overwrite"
  create_delta_table(usageInfoDf, usageInfoDfSchema, mode, usageInfoDfPath,max_date,min_date)
else:
  table="digitalcarkey.nodatalog"
  log_message="No data available for the day for Digital Car Key usage info"
  curr_date=datetime.date((todays_date.year), (todays_date.month),(todays_date.day))
  spark.sql("""insert into {} select '{}','{}' """.format(table,curr_date,log_message))


# COMMAND ----------

# DBTITLE 1,write user Info to delta table
if userInfoDf.rdd.isEmpty() != True:
  max_date = userInfoDf.select("date").rdd.max()[0]
  min_date = userInfoDf.select("date").rdd.min()[0]
  userInfoDfSchema = "digitalcarkey.digitalcarkeyuserinfo"
  userInfoDfPath = "dbfs:/mnt/digitalcarkey/digitalcarkeyuserinfo"
  mode = "overwrite"
  create_delta_table(userInfoDf, userInfoDfSchema, mode, userInfoDfPath,max_date,min_date)
else:
  table="digitalcarkey.nodatalog"
  log_message="No data available for the day for Digital Car Key user info"
  curr_date=datetime.date((todays_date.year), (todays_date.month),(todays_date.day))
  spark.sql("""insert into {} select '{}','{}' """.format(table,curr_date,log_message))

# COMMAND ----------

# DBTITLE 1,Inserting an entry into cca_countrol.control table
cleanDf.createOrReplaceGlobalTempView("extractedDataFrame")
table="cca_control.control"
service="digitalcarkey".lower()
lasteventprocessed_ts=spark.sql("""select max(from_unixtime(event_ts,'yyyy-MM-dd HH:mm:ss')) eventts from  global_temp.extractedDataFrame""").collect()[0][0]
Numberofrecords=spark.sql("""select count(*) from global_temp.extractedDataFrame""").collect()[0][0]
spark.sql("""insert into {} select '{}',to_timestamp('{}'),'{}',current_timestamp(),'success'""".format(table,service,lasteventprocessed_ts,Numberofrecords))
