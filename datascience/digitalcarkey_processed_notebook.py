# Databricks notebook source
# DBTITLE 1,Import libraries
from pyspark.sql.functions import *
import pyspark.sql.functions as fn
from pyspark.sql.functions import col
from datetime import date, timedelta, datetime
from dateutil.relativedelta import relativedelta
from pyspark.sql.window import Window  
from pyspark.sql.functions import sum  

# COMMAND ----------

# DBTITLE 1,Date Range Filter
dateFormat = "%Y%m"
month = datetime.today() + relativedelta(months=-5)
month_var = month.strftime(dateFormat)
# print(month_var)

# COMMAND ----------

# DBTITLE 1,Parameters
region = spark.conf.get("spark.databricks.clusterUsageTags.managedResourceGroup")
servicename = "digital-car-key"

# COMMAND ----------

# DBTITLE 1,Import data engineering tables and dimension mapping
user = spark.table("digitalcarkey.digitalcarkeyuserinfo").withColumn('usage',col('paired_track_key_count') + col('shared_track_key_count') + col('paired_revoke_key_count') + col('shared_revoke_key_count'))
user = user.withColumn('active_count', (col('paired_track_key_count') + col('shared_track_key_count')) - (col('paired_revoke_key_count') - col('shared_revoke_key_count')))

usage = spark.table("digitalcarkey.digitalcarkeyusageinfo")
check_cols = user.columns

if "country" in check_cols:
  user = user.withColumnRenamed("country", "country")
else:
  user = user.withColumn("country", lit("Not Available"))

if "hu_variant" in check_cols:
  user = user.withColumnRenamed("hu_variant", "headunit")
else:
  user = user.withColumn("headunit", lit("Not Available")) 

if "region_name" in check_cols:
  user = user.withColumnRenamed("region_name", "region_name")
else:
  user = user.withColumn("region_name", lit("Not Available"))

if "carline" in check_cols:
  user = user.withColumnRenamed("carline", "carline")
else:
  user = user.withColumn("carline", lit("Not Available"))

if "branch" in check_cols:
  user = user.withColumnRenamed("branch", "branch")
else:
  user = user.withColumn("branch", lit("Not Available"))

if "series_name" in check_cols:
  user = user.withColumnRenamed("series_name", "series_name")
else:
  user = user.withColumn("series_name", lit("Not Available"))

if "typeclass_name" in check_cols:
  user = user.withColumnRenamed("typeclass_name", "typeclass_name")
else:
  user = user.withColumn("typeclass_name", lit("Not Available"))

if "engine_type" in check_cols:
  user = user.withColumnRenamed("engine_type", "engine_type")
else:
  user = user.withColumn("engine_type", lit("Not Available"))

if "ece" in region:
    user = user.withColumn("market", lit("ECE"))
else:
    user = user.withColumn("market", lit("AMAP"))


groupcols = [
  cols["headunit"], cols["regionname"], cols["region"] , cols["country"],cols["carline"],cols["branch"],cols["series_name"],cols["typeclass_name"],cols["engine_type"]
  ]

groupcols_month = [
  cols["period"],cols["headunit"], cols["regionname"], cols["region"] , cols["country"],cols["carline"],cols["branch"],cols["series_name"],cols["typeclass_name"],cols["engine_type"]
  ]

regioncols = [
  cols["regionname"], cols["headunit"], cols["region"] , cols["country"],cols["carline"],cols["branch"],cols["series_name"],cols["typeclass_name"],cols["engine_type"]
  ]

fillcols = [
  "country", "region_name", "headunit", "carline", "branch","series_name","typeclass_name","engine_type"
  ]


def slicer_fix(table):
  slicers = ["country", "region_name", "headunit", "carline", "branch","series_name","typeclass_name","engine_type"]
  for i in slicers:
    lit_slicer = "Unknown " + i
    lit_slicer = lit_slicer.title()
    lit_slicer = lit_slicer.replace("_", " ").replace("Name","")
    table = table.withColumn(i,
      when(
          lower(col(i)).contains("unknown"),lit(lit_slicer)
          )\
      .when(
          lower(col(i)).contains("available"),lit(lit_slicer)
          )\
      .when(
          col(i).isNull(),lit(lit_slicer)
          )\
      .when(
          lower(col(i)).contains("null"),lit(lit_slicer)
          )\
      .when(
          lower(col(i)).contains("other"),lit(lit_slicer)
          )\
      .when(
          lower(col(i)).contains("masked"),lit(lit_slicer)
          )\
          .otherwise(col(i))
        )
  return table

user = slicer_fix(user)

# COMMAND ----------

# DBTITLE 1,Column mapping
factuser = user.select(*selectcols)
factuser = factuser.withColumn("datediff", datediff(current_date(), col("date")))
factuser = factuser.withColumn("period", date_format(col("date"), "yyyyMM"))
# factuser.display()

factuser_28days = factuser.filter(col("datediff").between(1,28))
factuser_56days = factuser.filter(col("datediff").between(29,56))

# COMMAND ----------

# DBTITLE 1,28 day metrics
# Active users

"""Add a new column to the factuser DataFrame called "cumulative_active_count", which calculates the cumulative sum of the "active_count" column over the previously defined window.
Add another new column to the data called "is_active", which is set to True if the "cumulative_active_count" is greater than 0, indicating that the user has been active.
Calculates the monthly active users by first adding a cumulative active count column, determining if a user is active or not from the past data and grouping by month """

window_spec = Window.partitionBy("identifier").orderBy("date").rowsBetween(Window.unboundedPreceding, Window.currentRow)
data_with_cumulative_active_28days = factuser_28days.withColumn("cumulative_active_count", sum("active_count").over(window_spec))
data_with_is_active_28days = data_with_cumulative_active_28days.withColumn("is_active", col("cumulative_active_count") > 0) 
activeusers_28days_latest = data_with_is_active_28days.groupby(*groupcols).agg(countDistinct(cols["identifier"]).alias("value1"))

data_with_cumulative_active_56days = factuser_56days.withColumn("cumulative_active_count", sum("active_count").over(window_spec))
data_with_is_active_56days = data_with_cumulative_active_56days.withColumn("is_active", col("cumulative_active_count") > 0)
activeusers_28days_previous = data_with_is_active_56days.groupby(*groupcols).agg(countDistinct(cols["identifier"]).alias("value2"))
activeusers_28days = activeusers_28days_latest.join(activeusers_28days_previous, on = [*groupcols], how = 'outer')
activeusers_28days = activeusers_28days.withColumn("reference_date", lit(current_date() - 1)).withColumn("metric", lit("Active users 28 days"))

# Usage

activeusage_28days_latest = factuser_28days.groupby(*groupcols).agg(sum("usage").alias("value1"))
activeusage_28days_previous = factuser_56days.groupby(*groupcols).agg(sum("usage").alias("value2"))
activeusage_28days = activeusage_28days_latest.join(activeusage_28days_previous, on = [*groupcols], how = 'outer')
activeusage_28days = activeusage_28days.withColumn("reference_date", lit(current_date() - 1)).withColumn("metric", lit("Active usage 28 days"))

# Number of devices that key has been paired
pairedkey_28days_latest = factuser_28days.groupby(*groupcols).agg(sum("paired_track_key_count").alias("value1"))
pairedkey_28days_previous = factuser_56days.groupby(*groupcols).agg(sum("paired_track_key_count").alias("value2"))
pairedkey_28days = pairedkey_28days_latest.join(pairedkey_28days_previous, on = [*groupcols], how = 'outer')
pairedkey_28days = pairedkey_28days.withColumn("reference_date", lit(current_date() - 1)).withColumn("metric", lit("No of paired devices 28 days"))

# Number of devices that key has been shared
sharedkey_28days_latest = factuser_28days.groupby(*groupcols).agg(sum("shared_track_key_count").alias("value1"))
sharedkey_28days_previous = factuser_56days.groupby(*groupcols).agg(sum("shared_track_key_count").alias("value2"))
sharedkey_28days = sharedkey_28days_latest.join(sharedkey_28days_previous, on = [*groupcols], how = 'outer')
sharedkey_28days = sharedkey_28days.withColumn("reference_date", lit(current_date() - 1)).withColumn("metric", lit("No of shared devices 28 days"))


# Number of Notification to owner when friend deletes the key
shared_revoke_key_noti_28days_latest = factuser_28days.groupby(*groupcols).agg(sum("shared_revoke_key_notification_count").alias("value1"))
shared_revoke_key_28days_previous = factuser_56days.groupby(*groupcols).agg(sum("shared_revoke_key_notification_count").alias("value2"))
shared_revoke_key_noti_28days = shared_revoke_key_noti_28days_latest.join(shared_revoke_key_noti_28days_previous, on = [*groupcols], how = 'outer')
shared_revoke_key_noti_28days = shared_revoke_key_noti_28days.withColumn("reference_date", lit(current_date() - 1)).withColumn("metric", lit("No of shared revoke key notification 28 days"))

# COMMAND ----------

# DBTITLE 1,Month Trend Metrics
# Active users
window_spec = Window.partitionBy("identifier").orderBy("date").rowsBetween(Window.unboundedPreceding, Window.currentRow)
## Add a new column to the factuser DataFrame called "cumulative_active_count", which calculates the cumulative sum of the "active_count" column over the previously defined window.
data_with_cumulative_active_monthly = factuser.withColumn("cumulative_active_count", sum("active_count").over(window_spec))
## Add another new column to the data called "is_active", which is set to True if the "cumulative_active_count" is greater than 0, indicating that the user has been active.
data_with_is_active_monthly = data_with_cumulative_active_monthly.withColumn("is_active", col("cumulative_active_count") > 0)
## calculates the monthly active users by first adding a cumulative active count column, determining if a user is active or not from the past data and grouping by month
activeusers_monthly = data_with_is_active_monthly \  
    .withColumn("period", date_format(col("date"), "yyyyMM"))
    .groupBy(*groupcols_month) \  
    .agg(countDistinct("identifier").alias("value1")) \  
    .orderBy("period")  
activeusers_monthly = activeusers_monthly.withColumn("metric", lit("Active users monthly"))
# activeusers_monthly.display()

# Usage

activeusage_monthly = factuser.groupby(*groupcols_month).agg(sum('usage')).alias("value1")
activeusage_monthly = activeusage_monthly.withColumn("metric", lit("Active usage monthly"))

# activeusage_monthly.display()

# Number of devices that key has been paired
pairedkey_monthly = factuser.groupby(*groupcols_month).agg(sum('paired_track_key_count')).alias("value1")
pairedkey_monthly = pairedkey_monthly.withColumn("metric", lit("No of paired devices monthly"))

# Number of devices that key has been shared
sharedkey_monthly = factuser.groupby(*groupcols_month).agg(sum('shared_track_key_count')).alias("value1")
sharedkey_monthly = sharedkey_monthly.withColumn("metric", lit("No of shared devices monthly"))

# Number of Notification to owner when friend deletes the key
shared_revoke_key_noti_monthly = factuser.groupby(*groupcols_month).agg(sum('shared_track_key_count')).alias("value1")
shared_revoke_key_noti_monthly = shared_revoke_key_noti_monthly.withColumn("metric", lit("No of shared revoke key notification monthly"))


# COMMAND ----------

# DBTITLE 1,Union all tables and derive region mapping table
processed_28days = activeusers_28days.unionByName(activeusage_28days, allowMissingColumns = True)
processed_28days = processed_28days.unionByName(pairedkey_28days, allowMissingColumns = True)
processed_28days = processed_28days.unionByName(sharedkey_28days, allowMissingColumns = True)
processed_28days = processed_28days.unionByName(shared_revoke_key_noti_28days, allowMissingColumns = True)
processed_28days = processed_28days.withColumn("Table_partition", lit("28 day metrics"))
processed_28days = processed_28days.na.fill(
  value="Not Available", subset=fillcols
  )


# processed_28days.display()

processed_month = activeusers_monthly.unionByName(activeusage_monthly, allowMissingColumns = True)
processed_month = processed_month.unionByName(pairedkey_monthly, allowMissingColumns = True)
processed_month = processed_month.unionByName(sharedkey_monthly, allowMissingColumns = True)
processed_month = processed_month.unionByName(shared_revoke_key_noti_monthly, allowMissingColumns = True)
processed_month = processed_month.withColumn("Table_partition", lit("Monthly metrics"))
processed_month = processed_month.na.fill(
  value="Not Available", subset=fillcols
  ).filter(col("period")>=month_var)
# processed_month.display()

userfreq = userfreq.withColumn("Table_partition", lit("Frequency table")).na.fill(
  value="Not Available", subset=fillcols
  ).filter(col("period")>=month_var)

finaldf = processed_28days.unionByName(processed_month, allowMissingColumns = True)
finaldf = finaldf.withColumn("Join_key", concat(*regioncols))
# finaldf.display()

regionmappingDf = finaldf.select(*regioncols)
regionmappingDf = regionmappingDf.withColumn("Join_key", concat(*regioncols)).withColumn("Table_partition", lit("Region Mapping"))
regionmappingDf = regionmappingDf.distinct()
# regionmappingDf.display()

processedDf = finaldf.unionByName(regionmappingDf, allowMissingColumns = True)
processedDf = processedDf.withColumn("Service_name", lit(servicename))
processedDf = processedDf.na.fill(value=0, subset=["value1", "value2"])
processedDf.cache()
# processedDf.display()

# COMMAND ----------

# DBTITLE 1,Delta function and write to ADLS
def create_delta_tble(df, schema, mode, path):
  df.write.format('delta').option("overwriteSchema", "true").saveAsTable(schema, mode=mode,path=path)
  spark.sql('OPTIMIZE ' + schema)

# COMMAND ----------

schema = "digitalcarkey.digitalcarkey_processed_table"
mode = "overwrite"
path="/mnt/digitalcarkey/datascience/digitalcarkey_processed_table"
create_delta_tble(processedDf, schema, mode, path)

# COMMAND ----------

processedDf.unpersist()

# COMMAND ----------


