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
# тут ошибка
    df_group = df.groupBy("user_id", "city") \
            .agg(F.max("date").alias("max_date")) \
            .selectExpr(["user_id", "city as home_city", "max_date"])
    
    window_by_user = Window.partitionBy("user_id").orderBy("date")
    
    # смена города
    df_with_city_change = df.withColumn(
        "prev_city",
        F.lag("city", 1).over(window_by_user)
    ).withColumn(
        "city_changed",
        F.when(
            (F.col("city") != F.col("prev_city")) | F.col("prev_city").isNull(),
            True
        ).otherwise(False)
    )
    
    # ID каждому непрерывному периоду в городе
    window_by_user = Window.partitionBy("user_id").orderBy("date")
    df_with_period_id = df_with_city_change.withColumn(
        "period_id",
        F.sum(F.when(F.col("city_changed"), 1).otherwise(0))
        .over(window_by_user.rowsBetween(Window.unboundedPreceding, 0))
    )
    
    # длительность
    df_periods = df_with_period_id.groupBy(
        "user_id", "city", "period_id"
    ).agg(
        F.min("date").alias("period_start"),
        F.max("date").alias("period_end"),
        F.count("*").alias("days_count")
    ).withColumn(
        "period_length_days",
        F.datediff(F.col("period_end"), F.col("period_start")) + 1
    )
    
    df_long_periods = df_periods.filter(
        F.col("period_length_days") >= 4
    )
    
    window_by_user_desc = Window.partitionBy("user_id").orderBy(F.desc("period_end"))
    
    df_home_city = df_long_periods.withColumn(
        "row_num",
        F.row_number().over(window_by_user_desc)
    ).filter(F.col("row_num") == 1).select(
        "user_id",
        "city"
    ).withColumnRenamed("city", "home_city")

    df_last_city = df_group \
            .withColumn("rank", F.row_number().over(Window.partitionBy("user_id").orderBy(F.desc("max_date")))) \
            .where("rank = 1") \
            .selectExpr(["user_id", "home_city as act_city", "max_date"])
    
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
    
    result = df_last_city.join(df_home_city, "user_id") \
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
# home_city(date, depth, spark, events_base_path).show()
home_city(date, depth, spark, events_base_path).write.mode("overwrite").parquet(f'{output_base_path}/date={date}')