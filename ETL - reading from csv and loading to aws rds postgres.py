# Databricks notebook source
dbutils.fs.rm('/FileStore/tables', True)

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import lit, col, explode
import pyspark.sql.functions as f

#EXTRACT
spark = SparkSession.builder.appName('ETL').getOrCreate()
df = spark.read.text('/FileStore/tables/WordData.txt')

# COMMAND ----------

display(df)

# COMMAND ----------

#TRANSFORMATION
df2 = df.withColumn("splittedData", f.split("value", " "))
df3 = df2.withColumn("words", explode("splittedData"))
wordsDF = df3.select("words")
wordCount = wordsDF.groupBy("words").count()

# COMMAND ----------

display(wordCount)

# COMMAND ----------

# LOADING

driver = "org.postgresql.Driver"
url = "jdbc:postgresql://database-1.c0sanhw4ymut.us-west-2.rds.amazonaws.com/" 
# always put jdbc:postgresql:// before dburl
#always put slash at the end of dburl
table = "ahmad_schema_pyspark.WordCount"
user = "postgres"
password = ""

wordCount.write.format("jdbc").option("driver", driver).option("url",url).option("dbtable", table).option("mode", "append").option("user",user).option("password", password).save()