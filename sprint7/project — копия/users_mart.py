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

def home_city(date, depth, spark, events_base_path) -> DataFrame:
    df = events_with_city(date, depth, spark, events_base_path) \
            .where("event_type = 'message'") \
            .selectExpr("event.message_from as user_id", "city", "date")
    
    df_group = df.groupBy("user_id", "city") \
            .agg(F.min("date").alias("min_date"), F.max("date").alias("max_date")) \
            .orderBy("user_id", "city") \
            .withColumn("delta", F.datediff("max_date", "min_date") + F.lit(1)) \
            .where("delta > 4") \
            .selectExpr(["user_id", "city as home_city", "max_date"])
    
    df_last_city = df_group \
            .withColumn("rank", F.row_number().over(Window.partitionBy("user_id").orderBy(F.desc("max_date")))) \
            .where("rank = 1") \
            .selectExpr(["user_id", "home_city as act_city"])
    
    travel_count = df.distinct() \
                    .groupBy("user_id") \
                    .agg(F.count("*").alias("travel_count"))
    
    travel_array = df.orderBy("user_id", "date") \
                    .select("user_id", "city") \
                    .withColumn("prev_city", F.lag("city", 1).over(Window.partitionBy("user_id").orderBy(F.monotonically_increasing_id()))) \
                    .filter((F.col("city") != F.col("prev_city")) | F.col("prev_city").isNull()) \
                    .drop("prev_city") \
                    .groupBy("user_id") \
                    .agg(F.collect_list("city").alias("cities_array")) \
                    .orderBy("user_id")
    
    result = df_last_city.join(df_group, "user_id") \
                .select("user_id", "act_city", "home_city", "max_date") \
                .join(travel_count, "user_id") \
                .join(travel_array, "user_id") \
                .withColumn("timezone_city",
                    F.when(
                        F.col("act_city").isin([
                            "Maitland", "Newcastle", "Wollongong"
                        ]), "Sydney"
                    ).when(
                        F.col("act_city").isin([
                            "Cranbourne", "Geelong", "Ballarat", "Bendigo"
                        ]), "Melbourne"
                    ).when(
                        F.col("act_city").isin([
                            "Gold Coast", "Townsville", "Ipswich", "Cairns", 
                            "Toowoomba", "Mackay", "Rockhampton"
                        ]), "Brisbane"
                    ).when(
                        F.col("act_city") == "Launceston", "Hobart"
                    ).when(
                        F.col("act_city") == "Bunbury", "Perth"
                    ).otherwise(
                        F.col("act_city")  # для Sydney, Melbourne, Brisbane, Perth, Adelaide, Canberra, Hobart, Darwin
                    )
                ).withColumn("local_time", 
                    F.from_utc_timestamp(F.col("max_date"), F.concat(F.lit("Australia/"), F.col('timezone_city')))
                ).drop("timezone_city")
        
    return result

# date = str('2022-05-25')
# depth = int('5')
# events_base_path = str('/user/master/data/geo/events')

date = sys.argv[1]
depth = sys.argv[2]
events_base_path = sys.argv[3]
output_base_path = sys.argv[4]

home_city(date, days_count, spark, events_base_path).write.mode("overwrite").parquet(f'{output_base_path}/date={date}')