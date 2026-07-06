from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as f
from pyspark.sql.types import StructType, StructField, DoubleType, StringType, TimestampType

# необходимая библиотека с идентификатором в maven
# вы можете использовать ее с помощью метода .config и опции "spark.jars.packages"
spark_jars_packages = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0"

# настройки security для кафки
# вы можете использовать из с помощью метода .options(**kafka_security_options)
kafka_security_options = {
    'kafka.security.protocol': 'SASL_SSL',
    'kafka.sasl.mechanism': 'SCRAM-SHA-512',
    'kafka.sasl.jaas.config': 'org.apache.kafka.common.security.scram.ScramLoginModule required username=\"de-student\" password=\"ltcneltyn\";',
}

incomming_message_schema = StructType([
                        StructField("client_id", StringType(), True),
                        StructField("timestamp" , TimestampType(), True),
                        StructField("lat" , DoubleType(), True),
                        StructField("lon" , DoubleType(), True)
                    ])

TOPIC_NAME = 'student.topic.cohort9.eclipse337'

def spark_init() -> SparkSession:
    return SparkSession \
        .builder \
        .appName('task_1') \
        .config('spark.jars.packages', spark_jars_packages) \
        .getOrCreate()


def load_df(spark: SparkSession) -> DataFrame:
    return spark.readStream \
            .format('kafka') \
            .option('kafka.bootstrap.servers', 'rc1b-2erh7b35n4j4v869.mdb.yandexcloud.net:9091') \
            .options(**kafka_security_options) \
            .option('subscribe', TOPIC_NAME) \
            .load()


def transform(df: DataFrame) -> DataFrame:
    df_type = df.select(f.from_json(f.col('value').cast('string'), incomming_message_schema).alias('data')).select('data.*')
    return df_type.dropDuplicates(['client_id', 'timestamp']).withWatermark('timestamp', '10 minute')


spark = spark_init()

source_df = load_df(spark)
output_df = transform(source_df)
output_df.printSchema()

query = (output_df
         .writeStream
         .outputMode("append")
         .format("console")
         .option("truncate", False)
         .trigger(once=True)
         .start())
try:
    query.awaitTermination()
finally:
    query.stop()