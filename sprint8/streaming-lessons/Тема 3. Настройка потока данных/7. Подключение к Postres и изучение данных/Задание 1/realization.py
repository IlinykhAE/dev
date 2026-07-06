from pyspark.sql import SparkSession

spark = (
        SparkSession.builder.appName('task_1') \
        .config("spark.jars.packages", "org.postgresql:postgresql:42.4.0") \
        .getOrCreate()
    )

df = (spark.read
        .format('jdbc') \
        .option('url', 'jdbc:postgresql://rc1a-fswjkpli01zafgjm.mdb.yandexcloud.net:6432/de') \
        .option('driver', 'org.postgresql.Driver') \
        .option('user', 'student') \
        .option('password', 'de-student') \
        .option('dbtable', 'marketing_companies') \
        .load())
df.count()