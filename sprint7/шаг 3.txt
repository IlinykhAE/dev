import datetime
import sys
import pyspark.sql.functions as F
from pyspark.sql.window import Window
from pyspark.sql.functions import asc, desc
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import DoubleType


spark = SparkSession.builder \
                    .master("local") \
                    .appName("Learning DataFrames") \
                    .getOrCreate()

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
                            .where("rank = 1")
    
    return events_city_cor_num

def create_geo_zones_mart_simple(date, depth, spark, events_base_path):
    df = events_with_city(date, depth, spark, events_base_path)
    df_with_periods = df.withColumn("month", F.date_trunc("month", F.col("date"))
    ).withColumn("week", F.date_trunc("week", F.col("date")))
    
    df_with_first_message = df_with_periods.withColumn("row_num", F.row_number().over(Window.partitionBy("event.message_from").orderBy("date"))) \
                                .select("month", "week", "city", "event_type", "row_num") \
                                .withColumnRenamed("city", "zone_id")
    
    weekly = df_with_first_message \
            .groupBy("month", "week", "zone_id") \
            .agg(F.sum(F.when(F.col("event_type") == "message", 1).otherwise(0)).alias("week_message"), 
                    F.sum(F.when(F.col("event_type") == "reaction", 1).otherwise(0)).alias("week_reaction"),
                    F.sum(F.when(F.col("event_type") == "subscription", 1).otherwise(0)).alias("week_subscription"),
                    F.sum(F.when((F.col("row_num") == 1) & (F.col("event_type") == "message"), 1).otherwise(0)).alias("week_user"))
    
    monthly = weekly \
            .withColumn("month_message", F.sum("week_message").over(Window.partitionBy("month", "zone_id"))) \
            .withColumn("month_reaction", F.sum("week_reaction").over(Window.partitionBy("month", "zone_id"))) \
            .withColumn("month_subscription", F.sum("week_subscription").over(Window.partitionBy("month", "zone_id"))) \
            .withColumn("month_user", F.sum("week_user").over(Window.partitionBy("month", "zone_id")))
    
    return monthly

# date = str('2022-05-25')
# depth = int('5')
# events_base_path = str('/user/master/data/geo/events')

date = sys.argv[1]
depth = sys.argv[2]
events_base_path = sys.argv[3]
output_base_path = sys.argv[4]

create_geo_zones_mart_simple(date, days_count, spark, events_base_path).write.mode("overwrite").parquet(f'{output_base_path}/date={date}')