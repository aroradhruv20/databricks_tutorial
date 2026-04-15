# Databricks notebook source
# MAGIC %md
# MAGIC  # --Pradnyavant questions
# MAGIC  # json/parquet file flatten
# MAGIC  # case when clauses
# MAGIC  # read and write file
# MAGIC  # joins
# MAGIC  # how to create a DF
# MAGIC  # reading modes (permissive(default), dropmalformed, failfast)
# MAGIC  # coalesce/reparition
# MAGIC  # 
# MAGIC  # Dynamic df
# MAGIC  # catelouge table
# MAGIC  # 
# MAGIC  # spark and spark.sql

# COMMAND ----------

# MAGIC %md
# MAGIC https://spark.apache.org/docs/3.5.3/sql-data-sources-csv.html

# COMMAND ----------

from pyspark.sql.functions import flatten
df = spark.createDataFrame([([[1, 2, 3], [4, 5], [6]],), ([None, [4, 5]],)], ['data'])
df.show(truncate=False)

# COMMAND ----------

df.select(flatten(df.data)).show()

# COMMAND ----------

df = spark.createDataFrame([('Priya', 25), ('Vidhi', 26), ('Nikita', 27)], ['Name', 'Age'])
df.show()

# COMMAND ----------

df.selectExpr("*","CASE WHEN age == 25 THEN  'one' WHEN age == 26 THEN  'two' ELSE 'other' END AS value_desc").show()