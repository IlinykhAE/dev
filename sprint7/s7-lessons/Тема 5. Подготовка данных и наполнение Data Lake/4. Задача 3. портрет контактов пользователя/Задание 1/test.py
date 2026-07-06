import datetime
import sys
import pyspark.sql.functions as F
from pyspark.sql.window import Window
from pyspark.sql.functions import asc, desc
from pyspark.sql import SparkSession, DataFrame


spark = SparkSession.builder \
                    .master("local") \
                    .appName("Learning DataFrames") \
                    .getOrCreate()

def input_event_paths(date, depth, events_base_path):
    dt = datetime.datetime.strptime(date, '%Y-%m-%d')
    return [f"{events_base_path}/date={(dt - datetime.timedelta(days=x)).strftime('%Y-%m-%d')}" for x in
            range(depth)]

def verified_tags(date, depth, spark, events_base_path) -> DataFrame:
    reaction_paths = input_event_paths(date, depth, events_base_path)
    subscription = spark.read\
    .option("basePath", events_base_path)\
    .parquet(*reaction_paths)\
    .where("event_type='message' and event.channel_id is not null")
#     id каналов, на которые подписан
    message_in_channel = subscription.select('event.channel_id', 'event.message_id', F.explode(F.col("event.tags")).alias("tag"))
#     верифицированные тэги
    verified_tags = spark.read.parquet("/user/master/data/snapshots/tags_verified/actual")
    channel_verified_tags = message_in_channel.join(verified_tags, "tag", "left_anti")
    return channel_verified_tags

def subscription_channel(date, depth, spark, events_base_path) -> DataFrame:
    reaction_paths = input_event_paths(date, depth, events_base_path)
    subscription = spark.read\
    .option("basePath", events_base_path)\
    .parquet(*reaction_paths)\
    .where("event_type='subscription'")
#     id каналов, на которые подписан
    subscription_channel = subscription.selectExpr(['event.user as user_id', 'event.subscription_channel as channel_id'])
    
    channel_verified_tags = verified_tags(date, depth, spark, events_base_path)
    user_channel_message = subscription_channel.join(channel_verified_tags, 'channel_id', 'left') \
            .drop('channel_id') \
            .where("tag is not null")
    sum_tags = user_channel_message \
        .groupBy("user_id", "tag")\
        .agg(F.count("*").alias("tag_count"))\
        .withColumn("rank", F.row_number().over(Window.partitionBy("user_id")\
        .orderBy(F.desc("tag_count"), F.desc("tag"))))\
        .where("rank <= 3")\
        .groupBy("user_id")\
        .pivot("rank", [1, 2, 3])\
        .agg(F.first("tag"))\
        .withColumnRenamed("1", "sub_verified_tag_top_1")\
        .withColumnRenamed("2", "sub_verified_tag_top_2")\
        .withColumnRenamed("3", "sub_verified_tag_top_3")    
    return sum_tags

def reaction_tag_count(date, depth, spark, events_base_path) -> DataFrame:
    reaction_paths = input_event_paths(date, depth, events_base_path)
    reactions = spark.read\
    .option("basePath", events_base_path)\
    .parquet(*reaction_paths)\
    .where("event_type='reaction'")

    all_message_tags = spark.read.parquet(events_base_path)\
    .where("event_type='message' and event.message_channel_to is not null")\
    .select(F.col("event.message_id").alias("message_id"),
            F.col("event.message_from").alias("user_id"),
            F.explode(F.col("event.tags")).alias("tag")
    )
    
# добавили тэги
    reaction_tags = reactions\
    .select(F.col("event.reaction_from").alias("contact_id"), 
            F.col("event.message_id").alias("message_id"), 
            F.col("event.reaction_type").alias("reaction_type")
    ).join(all_message_tags.select("message_id", "tag"), "message_id")
    
# группировка по "user_id", "tag", "reaction_type"
    reaction_tops = reaction_tags\
    .groupBy("contact_id", "tag", "reaction_type")\
    .agg(F.count("*").alias("tag_count"))
    
    return reaction_tops

def direct_tag_top(date, depth, spark, events_base_path) -> DataFrame:
    reaction_paths = input_event_paths(date, depth, events_base_path)
    dialog = spark.read\
        .option("basePath", events_base_path)\
        .parquet(*reaction_paths)\
        .where("event_type='message' and event.message_to is not null")
#     id контактов, которым писал
    dialog_list = dialog.selectExpr(['event.message_from as user_id', 'event.message_to as contact_id'])
    contact_reaction = dialog_list \
                        .join(reaction_tag_count(date, depth, spark, events_base_path), "contact_id", "left")
    
    contact_tag_all = contact_reaction \
    .selectExpr(['user_id', 'tag', 'reaction_type', 'tag_count']) \
    .groupBy('user_id', 'tag', 'reaction_type') \
    .agg(F.sum('tag_count').alias('tag_count')) \
    .withColumn("rank", F.row_number().over(Window.partitionBy("user_id", "reaction_type")\
    .orderBy(F.desc("tag_count"), F.desc("tag"))))\
    .where("rank <= 3")\
    .groupBy("user_id", "reaction_type")\
    .pivot("rank", [1, 2, 3])\
    .agg(F.first("tag"))

    like_tops = contact_tag_all\
    .where("reaction_type = 'like'")\
    .drop("reaction_type")\
    .withColumnRenamed("1", "direct_like_tag_top_1")\
    .withColumnRenamed("2", "direct_like_tag_top_2")\
    .withColumnRenamed("3", "direct_like_tag_top_3")

    dislike_tops = contact_tag_all\
    .where("reaction_type = 'dislike'")\
    .drop("reaction_type")\
    .withColumnRenamed("1", "direct_dislike_tag_top_1")\
    .withColumnRenamed("2", "direct_dislike_tag_top_2")\
    .withColumnRenamed("3", "direct_dislike_tag_top_3")

    result = like_tops\
    .join(dislike_tops, "user_id", "full_outer")
    return result

def connection_interests_d7(date, depth, spark, events_base_path) -> DataFrame:
    result = direct_tag_top(date, depth, spark, events_base_path) \
                .join(subscription_channel(date, depth, spark, events_base_path), 'user_id', 'right')
    return result

def main():
    date = str('2022-05-25')
    days_count = int('7')
    events_base_path = str('/user/ilinykhae/data/events')
    output_base_path = str('/user/ilinykhae/data/analytics/connection_interests_d7')
#     date = sys.argv[1]
#     depth = sys.argv[2]
#     events_base_path = sys.argv[3]
#     output_base_path = sys.argv[4]
#     connection_interests_d7(date, days_count, spark, events_base_path).write.mode("overwrite").parquet(f'{output_base_path}/date={date}')
    print(connection_interests_d7(date, days_count, spark, events_base_path).count())

if __name__ == "__main__":
        main()