import datetime
import sys
import pyspark.sql.functions as F
from pyspark.sql.window import Window
from pyspark.sql.functions import asc, desc
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import DoubleType
from pyspark.sql.functions import current_date


spark = SparkSession.builder \
                    .master("local") \
                    .appName("Learning DataFrames") \
                    .getOrCreate()


date = str('2022-05-25')
depth = int('5')
events_base_path = str('/user/master/data/geo/events')

def input_event_paths(date, depth, events_base_path):
    dt = datetime.datetime.strptime(date, '%Y-%m-%d')
    return [f"{events_base_path}/date={(dt - datetime.timedelta(days=x)).strftime('%Y-%m-%d')}" for x in
            range(depth)]

def city() -> DataFrame:
    geo_city = spark \
                .read \
                .option('header', 'true') \
                .option('sep', ';') \
                .csv('/user/ilinykhae/data/analytics/geo/geo.csv')
    result = geo_city.withColumn("lat_city", 
                       F.regexp_replace(F.col("lat"), ",", ".").cast(DoubleType())) \
                     .withColumn("lon_city", 
                       F.regexp_replace(F.col("lng"), ",", ".").cast(DoubleType())) \
                     .drop('id', 'lat', 'lng')
    return result

def events_with_city(date, depth, spark, events_base_path) -> DataFrame:
    reaction_paths = input_event_paths(date, depth, events_base_path)
    events = spark.read\
    .option("basePath", events_base_path)\
    .parquet(*reaction_paths)
    
    events_with_city = events \
                .crossJoin(city())
    events_city_cor = events_with_city.withColumn("length", 
                                                    2 * 6371 * F.asin(
                                                                    F.sqrt(
                                                                        F.pow(
                                                                            F.sin((F.radians(F.col("lat_city"))-F.radians(F.col("lat")))/F.lit(2)), 2) + F.cos(F.radians(F.col("lat_city"))) * F.cos(F.radians(F.col("lat"))) * F.pow(F.sin((F.radians(F.col("lon_city"))-F.radians(F.col("lon")))/F.lit(2)), 2))))
    events_city_cor_num = events_city_cor \
                            .withColumn("rank", F.row_number().over(Window.partitionBy("event", "event_type", "lat", "lon", "date") \
                            .orderBy(F.asc("length")))) \
                            .where("rank = 1") \
                            .select("event.message_from", "city", "date")
    
    result = events_city_cor_num \
                .withColumn("timezone_city",
                    F.when(
                        F.col("city").isin([
                            "Maitland", "Newcastle", "Wollongong"
                        ]), "Sydney"
                    ).when(
                        F.col("city").isin([
                            "Cranbourne", "Geelong", "Ballarat", "Bendigo"
                        ]), "Melbourne"
                    ).when(
                        F.col("city").isin([
                            "Gold Coast", "Townsville", "Ipswich", "Cairns", 
                            "Toowoomba", "Mackay", "Rockhampton"
                        ]), "Brisbane"
                    ).when(
                        F.col("city") == "Launceston", "Hobart"
                    ).when(
                        F.col("city") == "Bunbury", "Perth"
                    ).otherwise(
                        F.col("city")  # для Sydney, Melbourne, Brisbane, Perth, Adelaide, Canberra, Hobart, Darwin
                    )
                ).withColumn("local_time", 
                    F.from_utc_timestamp(F.col("date"), F.concat(F.lit("Australia/"), F.col('timezone_city')))
                ).drop("timezone_city", "date").withColumnRenamed("message_from", "user_id")
    
    return result

def users_in_1_channels(date, depth, spark, events_base_path):
    reaction_paths = input_event_paths(date, depth, events_base_path)
    events = spark.read\
    .option("basePath", events_base_path)\
    .parquet(*reaction_paths)\
    .where("event_type='message' and event.channel_id is not null")
    
    df = events.select(F.col("event.message_from").alias("user_id"), "event.channel_id").distinct()
    uniq_channel = df.alias("t1").join(df.alias("t2"), F.col("t1.channel_id") == F.col("t2.channel_id"), "inner") \
                    .where(F.col("t1.user_id") != F.col("t2.user_id")) \
                    .select(F.col("t1.user_id").alias("user_id"), F.col("t2.user_id").alias("friend_id"))
    df_message = events.select(F.col("event.message_from").alias("sender"), F.col("event.message_to").alias("receiver")).distinct()
    
    uniq_users_channels = uniq_channel.alias("channel") \
                .join(df_message.alias("msg"), 
                   ((F.col("channel.user_id") == F.col("msg.sender")) &
                   (F.col("channel.friend_id") == F.col("msg.receiver"))) |
                   ((F.col("channel.user_id") == F.col("msg.receiver")) &
                   (F.col("channel.friend_id") == F.col("msg.sender"))),
                  "left_anti")
    
    
#    тут была ошибка, добавил фильтрацию по макс дате 
    df_city = events.select(
        F.col("event.message_from").alias("user_id"), F.col("date"), 
        "lat", 
        "lon"
    ).distinct()
    
    df_city_max_date = df_city \
                    .withColumn("max_date", F.max("date").over(Window.partitionBy("user_id"))) \
                    .where(F.col("max_date") == F.col("date")) \
                    .drop("max_date")

    uniq_users_channels_city = uniq_users_channels \
    .join(df_city_max_date.alias("user_city"), "user_id") \
    .join(df_city_max_date.alias("friend_city"), 
          F.col("friend_id") == F.col("friend_city.user_id")) \
    .select(
        F.col("channel.user_id").alias("user_id"),  # явно указываем из channel
        "friend_id",
        F.col("user_city.lat").alias("user_lat"),
        F.col("user_city.lon").alias("user_lon"),
        F.col("friend_city.lat").alias("friend_lat"),
        F.col("friend_city.lon").alias("friend_lon")
    )
    km = uniq_users_channels_city.withColumn("length", 
        2 * 6371 * F.asin(
            F.sqrt(
                F.pow(
                    F.sin((F.radians(F.col("user_lat")) - F.radians(F.col("friend_lat"))) / F.lit(2)), 
                    2
                ) + 
                F.cos(F.radians(F.col("friend_lat"))) * 
                F.cos(F.radians(F.col("user_lat"))) * 
                F.pow(
                    F.sin((F.radians(F.col("user_lon")) - F.radians(F.col("friend_lon"))) / F.lit(2)), 
                    2
                )
            )
        )
    ).where(F.col("length") <= 1.0)
    
    result = km.select("user_id", "friend_id") \
                .join(events_with_city(date, depth, spark, events_base_path), "user_id") \
                .withColumnRenamed("user_id", "user_left") \
                .withColumnRenamed("friend_id", "user_right") \
                .withColumnRenamed("city", "zone_id") \
                .withColumn("processed_dttm", current_date())
    
    
    return result


date = sys.argv[1]
depth = sys.argv[2]
events_base_path = sys.argv[3]
output_base_path = sys.argv[4]

users_in_1_channels(date, depth, spark, events_base_path).write.mode("overwrite").parquet(f'{output_base_path}/date={date}')