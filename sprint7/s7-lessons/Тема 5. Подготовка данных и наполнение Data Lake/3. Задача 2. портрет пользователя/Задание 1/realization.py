import datetime
import pyspark.sql.functions as F
import sys
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import asc, desc


def input_paths(date, depth):
    dt = datetime.datetime.strptime(date, '%Y-%m-%d')
    return [f"/user/ilinykhae/data/events/date={(dt-datetime.timedelta(days=x)).strftime('%Y-%m-%d')}/event_type=message" for x in range(depth)]

spark = SparkSession.builder \
                    .master("local") \
                    .appName("Learning DataFrames") \
                    .getOrCreate()


def tag_tops(date, depth, spark) -> DataFrame:
    paths = input_paths(date, depth)
    df = spark.read.parquet(*paths)
    df_group = df.where("event.message_channel_to is not null") \
            .selectExpr(["event.message_from as user", "explode(event.tags) as tag", "event.message_id as m_id"]) \
            .groupBy('user', 'tag') \
            .agg(F.expr("count(m_id) as suggested_count")) \
            .orderBy(asc('user'), desc('suggested_count'), desc('tag'))
    window_spec = Window.partitionBy("user").orderBy(desc("suggested_count"))
    df_rank_1 = df_group.withColumn("row_num", F.row_number().over(window_spec)) \
            .filter(F.col("row_num") == 1).selectExpr(['user', 'tag as tag_top_1'])
    df_rank_2 = df_group.withColumn("row_num", F.row_number().over(window_spec)) \
            .filter(F.col("row_num") == 2).selectExpr(['user', 'tag as tag_top_2'])
    df_rank_3 = df_group.withColumn("row_num", F.row_number().over(window_spec)) \
            .filter(F.col("row_num") == 3).selectExpr(['user', 'tag as tag_top_3'])
    df_result = df_group.select('user').distinct() \
                        .join(df_rank_1, "user", "left") \
                        .join(df_rank_2, "user", "left") \
                        .join(df_rank_3, "user", "left")
    return df_result

df = tag_tops('2022-06-04', 5, spark)
tag_tops('2022-06-04', 5, spark).repartition(1).write.parquet('/user/ilinykhae/data/tmp/tag_tops_06_04_5')
tag_tops('2022-05-04', 5, spark).repartition(1).write.parquet('/user/ilinykhae/data/tmp/tag_tops_05_04_5')
tag_tops('2022-05-04', 1, spark).repartition(1).write.parquet('/user/ilinykhae/data/tmp/tag_tops_05_04_1')
df.show()