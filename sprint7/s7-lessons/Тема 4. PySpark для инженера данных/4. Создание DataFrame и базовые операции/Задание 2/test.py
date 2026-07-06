from pyspark.sql import SparkSession

# Создаем сессию Spark
spark = SparkSession.builder \
    .appName("ExploreDataLake") \
    .getOrCreate()

# Путь к данным
path = "/user/master/data/events/date=2022-05-25"

# 1. Посмотреть файлы через Hadoop API
def list_hdfs_files(path):
    """Функция для просмотра файлов в HDFS"""
    hadoop_conf = spark._jsc.hadoopConfiguration()
    fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(hadoop_conf)
    hdfs_path = spark._jvm.org.apache.hadoop.fs.Path(path)
    
    try:
        files = fs.listStatus(hdfs_path)
        print(f"Файлы в {path}:")
        for file in files:
            print(f"  - {file.getPath().getName()} (размер: {file.getLen()} байт)")
        return files
    except Exception as e:
        print(f"Ошибка: {e}")
        return []

# Используем функцию
files = list_hdfs_files(path)