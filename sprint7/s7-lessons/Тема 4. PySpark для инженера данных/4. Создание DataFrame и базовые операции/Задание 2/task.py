import pyspark
from pyspark.sql import SparkSession


spark = SparkSession.builder \
                    .appName("task_2") \
                    .getOrCreate()

events = spark.read.load(
    path=r"C:\Dev\sprint7\s7-lessons\Тема 4. PySpark для инженера данных\4. Создание DataFrame и базовые операции\Задание 2\df.txt", 
    format='json')

events.show(10)
