# Databricks notebook source
from pyspark import SparkConf, SparkContext

conf = SparkConf().setAppName('list to rdd')
sc = SparkContext.getOrCreate(conf = conf)

data = [1,2,3,4,55,6]
rdd = sc.parallelize(data)

sqr_rdd = rdd.map(lambda x: x*2)
sqr_rdd.collect()


# COMMAND ----------

rdd = sc.textFile('/FileStore/tables/26_creating_RDD.txt')
rdd.collect()

# COMMAND ----------

rdd.flatMap(lambda x: x.split(' ')).count()

# COMMAND ----------

rdd.getNumPartitions()

# COMMAND ----------

rdd = rdd.repartition(5)
rdd.collect()

# COMMAND ----------

rdd.getNumPartitions()

# COMMAND ----------

rdd = rdd.coalesce(3)
rdd.collect()

# COMMAND ----------

rdd.getNumPartitions()

# COMMAND ----------

from pyspark.sql import SparkSession

# COMMAND ----------

spark = SparkSession.builder.appName('Dataframe').getOrCreate()

# COMMAND ----------

data1 = [('Arun', 23, 'HR'), ('Bob', 24, 'IT'), ('Cathy', 24, 'Finance')]
data2 = [('Arun', 'India'), ('Bob', 'Canada')]

df1  = spark.createDataFrame(data1, ['Name', 'Age', 'Dept'])
df2 = spark.createDataFrame(data2, ['Name', 'Country'])

# COMMAND ----------

df1.show()

# COMMAND ----------

df2.show()

# COMMAND ----------

inner_join = df1.join(df2, on='Name', how='inner')
inner_join.show()

# COMMAND ----------

df = spark.read.format(csv).load('path', inferSchema=True, header=True)

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, IntegerType, StringType

schema = StructType([
    StructField('age', StringType(), True),
    StructField("gender", StringType(), True),
    StructField("name", StringType(), True),
    StructField("course", StringType(), True),
    StructField("roll", StringType(), True),
    StructField("marks", IntegerType(), True),
    StructField("email", StringType(), True)
]) 

df = spark.read.options(header = 'True').schema(schema).csv('/FileStore/tables/StudentData.csv')

# COMMAND ----------

from pyspark.sql.functions import broadcast

small_df = spark.createDataFrame([('Priyanshi', 25, 'Engineer'), ('Vidhi', 26, 'Pilot')], ["Name", "Age", "Stream"])
#small_df.show()
broadcast_df = df1.join(broadcast(small_df), on='Age') #df should have 1 amtching column with small_df
broadcast_df.show()

# COMMAND ----------

spark = SparkSession.builder.appName('Optimization') \
    .config('spark.executor.memory', '2g') \
    .config('spark.driver.memory', '1g') \
    .config('spark.sql.shuffle.partitions', 200)\
        .getOrCreate()

# COMMAND ----------

df.write.format('csv').option('header', 'True').option('delimeter', ',').mode("overwrite").save('path')

# COMMAND ----------

df.write.format('parquet').option('header', 'True').mode("append").option('maxRecordsPerFile', 1000).partitionBy('DEPT', 'HR').save('/FileStore/tables/myData/file')

# COMMAND ----------

df = spark.read.format('csv').option('header', 'True').load('/FileStore/tilt_delimeter.txt', sep="|~", quote = ',', escape='"')

# COMMAND ----------

from pyspark.sql.functions import flatten
df = spark.createDataFrame([([[1, 2, 3], [4, 5], [6]],)], ['data'])
#df.show(truncate=False)
df.select(flatten(df.data)).show()

# COMMAND ----------

df.write.format('csv').option('header', 'True').option('delimeter', ',').mode("overwrite").save('/FileStore/tables/myData/file')

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import lit

df1 = spark.read.csv('/FileStore/tables/file1.csv', header = True, sep = "|")
#df1 = df1.withColumn('Gender', lit(None).cast('String'))
df1.show()

# COMMAND ----------



# COMMAND ----------

df2 = spark.read.csv('/FileStore/tables/file2.csv', header = True, sep = "|")
df2.show()

# COMMAND ----------

df1.union(df2).show()

# COMMAND ----------

new_df = df1.unionByName(df2, allowMissingColumns = True)

# COMMAND ----------

new_df.show()

# COMMAND ----------

spark.read.format('csv').option('header', 'True').option('mode', 'DROP_MALFORMED').load('path', header=True, sep='|', quote=',', escape='"')

# COMMAND ----------

df.write.format('csv').option('header', 'True').option('mode', 'overwrite').option('maxRecordsPerFile' 50).save('/FileStore/tables/output')

# COMMAND ----------

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName('Creating DF').getOrCreate()

# COMMAND ----------

df = spark.read.format('csv').load('/FileStore/tilt_delimeter.txt', header = True, inferSchema= True, sep = '~|', quote = ',', escape = '"')

# COMMAND ----------

df.show()

# COMMAND ----------

df = spark.read.csv()
df = spark.read.parquet()

# COMMAND ----------

df.write.format('parquet').option('header', 'True').mode('overwrite').partitionBy('', '').option('maxRecordsPerFile', 1000).save('/FileStote/output/tables')