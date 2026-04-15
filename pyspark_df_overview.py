# Databricks notebook source
#creating DF
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName('Creating simpler DF').getOrCreate()
data = [('Harry', 20, 'Non-mugloo'),('Hermoine', 20, 'Non-mugloo'),('Ron', 20, 'Non-mugloo') ]
df = spark.createDataFrame(data, ['Name', 'Age','Department'])
df.show()

# COMMAND ----------

#Converting df to rdd
#type(df)
rdd = df.rdd
#rdd.collect()
rdd.filter(lambda x: x['Name']=='Harry').collect()

# COMMAND ----------

#Reading a file from dbfs
fire_df = spark.read.format('csv').load('/databricks-datasets/learning-spark-v2/sf-fire/sf-fire-calls.csv', inferSchema=True, header=True)

#reading parquet similarly
flightTimeParquetDF = spark.read \
    .format("parquet") \
    .load("/FileStore/tables/dataSource/flight*.parquet")

# COMMAND ----------

#Direct methods
df = spark.read.csv('/FileStore/tables/StudentData.csv')
df = spark.read.parquet('/FileStore/tables/StudentData.parquet')
df = spark.read.json('/FileStore/tables/StudentData.json')

# COMMAND ----------

#Creating our own schema of file before reading a FILE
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

#Working with joins
data1 = [("Alice", 25), ("Bob", 30), ("Cathy", 27)]
data2 = [("Alice", "HR"), ("Bob", "IT"), ("David", "Finance")]

df1 = spark.createDataFrame(data1, ["Name", "Age"])
df2 = spark.createDataFrame(data2, ["Name", "Department"])

# COMMAND ----------

#inner join
inner_join_df = df1.join(df2, on="Name", how="inner")
inner_join_df.show()

# COMMAND ----------


# Left Join
left_join_df = df1.join(df2, on="Name", how="left")
left_join_df.show()

# COMMAND ----------

#Broadcasting joins
from pyspark.sql.functions import broadcast

small_df = spark.createDataFrame([('Priyanshi', 25, 'Engineer'), ('Vidhi', 26, 'Pilot')], ["Name", "Age", "Stream"])
#small_df.show()
broadcast_df = df.join(broadcast(small_df), on='Stream') #df should have 1 amtching column with small_df
broadcast_df.show()

# COMMAND ----------

#Spark config settings

spark = SparkSession.builder.appName('Optimization')\
    .config('spark.executor.memory', '2g')\
    .config('spark.driver.memory', '1g')\
    .config('spark.sql.shuffle.partitions', '50')\
    .getOrCreate()

print(spark)

# COMMAND ----------

"""Using explode function"""
from pyspark.sql.types import ArrayType, StructType, StructField, StringType, IntegerType
from pyspark.sql.functions import explode, split

# Sample DataFrame with an array column
data = [("Alice", ["Math", "Science"]), ("Bob", ["English", "History"])] #if they are not of ArrayType already, we would be using split method  outside of explode
df = spark.createDataFrame(data, ["Name", "Subjects"])

# Explode the array column
df_exploded = df.withColumn("Subject", explode("Subjects"))
df_exploded.show()

# COMMAND ----------

#writting to dbfs
left_join_df.write.mode('overwrite').options(header='True').csv('/FileStore/tables/myData/file')

#or general method below
#df.write.format('csv').option('header', 'True').option('delimeter', ',').mode("overwrite").save('/FileStore/tables/myData/file')

#parquet with defined partionBy
flightTimeParquetDF.write \
        .format("json") \
        .mode("overwrite") \
        .partitionBy("OP_CARRIER", "ORIGIN") \
        .option("maxRecordsPerFile", 10000) \
        .save('dataSink/json/')

# COMMAND ----------

#SPARK.sql
from pyspark.sql.functions import col, min, max
df = spark.read.format('csv').load('/FileStore/tables/StudentData.csv', header = True)
df.printSchema()

# COMMAND ----------

df = df.withColumn('age', col('age').cast('Integer')).withColumn('marks', col('marks').cast('Integer'))
df.printSchema()

# COMMAND ----------

#groupBy with multiple aggr function using agr()
from pyspark.sql.functions import col, min, max
df.groupBy('age', 'course').agg(min('marks').alias('min_marks'),max('marks').alias('max_marks')).show()

# COMMAND ----------

######RDD Streaming

from pyspark import SparkConf, SparkContext
from pyspark.streaming import StreamingContext

conf = SparkConf().setAppName('Streaming rdd')
sc = SparkContext.getOrCreate(conf  = conf)
ssc = StreamingContext(sc,1)

rdd = ssc.textFileStream('/FileStore/tables/output/')

rdd =rdd.countByValue()
rdd.pprint()
ssc.start()
ssc.awaitTerminationOrTimeout(100)

# COMMAND ----------

########DF Streaming
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("Sparking Streaming DF").getOrCreate()
word = spark.readStream.text("/FileStore/tables/output/")
word = word.groupBy("value").count()
word.writeStream.format("console").outputMode("complete").start()

display(word) #assume file is already placed in dir

# COMMAND ----------

df = spark.read.format('csv').load('/FileStore/tilt_delimeter.txt', sep = "~|", header = True, quote = ',', escape= '"')
df.show()

# COMMAND ----------

