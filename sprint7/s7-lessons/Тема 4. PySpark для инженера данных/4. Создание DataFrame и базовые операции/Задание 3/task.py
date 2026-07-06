import pyspark
from pyspark.sql import SparkSession


spark = SparkSession.builder \
                    .appName("task_2") \
                    .getOrCreate()

events = spark.read.load(
    path=r"C:\Dev\sprint7\s7-lessons\Тема 4. PySpark для инженера данных\4. Создание DataFrame и базовые операции\Задание 2\df.txt", 
    format='json')

events.write.option("header", True) \
        .partitionBy("channel_type") \
        .mode('append') \
        .save("/user/ilinykhae/analytics/test")


channels = spark.read.load(
    path="/user/ilinykhae/analytics/test/part-00000-beae86b3-af54-4415-8f29-31dd79cfe178-c000.snappy.parquet", 
    format='parquet')

channels.select("channel_type").orderby("channel_type").distinct().show()