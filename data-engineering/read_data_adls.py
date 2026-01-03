# Databricks notebook source
# DBTITLE 1,Import necessary modules for data processing
"""dataengineering_helper,common_helper are custom packages built for Connected car analytics data processing and. analytics
Source code available in https://dev.azure.com/daimler-mic/Data-Analytics/_git/cca_utils
"""

from cca_utils import dataengineering_helper as de 
from cca_utils import common_helper as h
from pyspark.sql.types import *
from datetime import date 
from datetime import timedelta 
import pyspark.sql.functions as F
import pyspark.sql.types as T

# COMMAND ----------

# DBTITLE 1,Reading the data from eventHub
"""
date_list utility will create a list of  last 5 days of data from 1 day before current date
readfilestodf utility will read last 5 days of data  starting from 1 day before current date into a dataframe.
jsonbodytoflatendDF utility will read the json body convert it into Dataframe,Flatten all the structType and Array type columns and return Dataframe
"""

#service=dbutils.widgets.get("service")
service = "digital-car-key"
datelist=de.date_list_service(service.lower())
# datelist = ['2023/07/05']
# datelist = []
# for i in range(1,30):
#   dt=date.today() - timedelta(days = i)
#   td=str(dt.year)+"/"+str(dt.month).zfill(2)+"/"+str(dt.day).zfill(2)
#   datelist+=[td]

path = "/mnt/temp-storage/"+ dbutils.secrets.get(scope="databricks-keyvault-scope",key="eventhub-2-path")
partition_num=12
data = de.readfilestodf(path,partition_num,datelist)


# COMMAND ----------

# DBTITLE 1,Create Global Temp View
data.createOrReplaceGlobalTempView("digitalcarkey")

# COMMAND ----------


