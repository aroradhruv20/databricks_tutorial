# Databricks notebook source
#Creating RDD with the help of python list
from pyspark import SparkConf, SparkContext

conf = SparkConf().setAppName('Creating RDD with the help of python list')
sc = SparkContext.getOrCreate(conf=conf)

data = [1,2,3,4,5]
rdd = sc.parallelize(data)

sqr_rdd = rdd.map(lambda x: x*2)
sqr_rdd.collect()
#print(type(sqr_rdd))

# COMMAND ----------

#reading file form dbfs
rdd = sc.textFile('/FileStore/tables/26_creating_RDD.txt')
rdd.collect()

# COMMAND ----------

#using map and flatMap functions
map_rdd = rdd.map(lambda x: x.split(' '))
#map_rdd.collect()
flatmap_rdd = rdd.flatMap(lambda x: x.split(' '))
flatmap_rdd.collect()

# COMMAND ----------

####to get the distinct count in file
flatmap_rdd.distinct().count()

# COMMAND ----------

###get the repeating count of values in file
flatmap_rdd.countByValue()

# COMMAND ----------

#to remove the duplicates from file
flatmap_rdd.distinct().collect()

# COMMAND ----------

'''
groupByKey groups values by keys and returns them as lists, while reduceByKey groups values by keys and applies a reduction function to compute the sum of values for each key
Performance: reduceByKey is more efficient than groupByKey for certain operations because it reduces data shuffling. 
'''
# Sample key-value pair RDD
data = [(“A”, 1), (“B”, 2), (“A”, 3), (“B”, 4), (“C”, 5)]

# Using groupByKey
grouped = rdd.groupByKey()
# Result: [(‘A’, [1, 3]), (‘B’, [2, 4]), (‘C’, [5])]

# Using reduceByKey
reduced = rdd.reduceByKey(lambda x, y: x + y)
# Result: [(‘A’, 4), (‘B’, 6), (‘C’, 5)]

# COMMAND ----------

#readiing text filw which has some strings
words_rdd = sc.textFile('/FileStore/tables/31_reading_len_of_textfile_words.txt')
words_rdd.collect()

# COMMAND ----------

words_rdd.flatMap(lambda x: x.split(' ')).map(lambda x: (x, len(x))).groupByKey().mapValues(list).collect()

# COMMAND ----------

#working with udfs with RDD
def foo(x):
    if x.startswith('H') or x.startswith('a'):
        return False
    else:
        return True

flatten_rdd = words_rdd.flatMap(lambda x: x.split(' '))
func_rdd = flatten_rdd.filter(foo)
func_rdd.collect()

# COMMAND ----------

#Saving RDD on dbfs
save_rdd = flatten_rdd.saveAsTextFile('/Filestore/tables/output/')

# COMMAND ----------

#Getting number of  partitions
rdd_read = sc.textFile('/Filestore/tables/output/')
rdd_read.getNumPartitions() 

# COMMAND ----------

#Repartitioning
rdd4 = rdd_read.repartition(5)
rdd4.getNumPartitions()

# COMMAND ----------

#coalesce
rdd_coalesce = rdd4.coalesce(2)
rdd_coalesce.getNumPartitions()

# COMMAND ----------

#Converting RDD into DF
rdd = sc.textFile('/FileStore/tables/StudentData.csv')
header = rdd.first()
#print(header)
rdd = rdd.filter(lambda x: x != header).map(lambda x: x.split(','))
rdd = rdd.map(lambda x: [int(x[0]), x[1], x[2], x[3], x[4], int(x[5]), x[6]])
rdd.collect()

# COMMAND ----------

#now will convert rdd into DF
columns = header.split(',')
df = rdd.toDF(columns)
df.show()

# COMMAND ----------

df.printSchema()

# COMMAND ----------

#Convertinf RDD into DF using StructType method
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

schema = StructType([
    StructField("age", IntegerType(), True),
    StructField("gender", StringType(), True),
    StructField("name", StringType(), True),
    StructField("course", StringType(), True),
    StructField("roll", StringType(), True),
    StructField("marks", IntegerType(), True),
    StructField("email", StringType(), True)
])

df = spark.createDataFrame(rdd, schema = schema)
df.printSchema()

# COMMAND ----------

df.show()