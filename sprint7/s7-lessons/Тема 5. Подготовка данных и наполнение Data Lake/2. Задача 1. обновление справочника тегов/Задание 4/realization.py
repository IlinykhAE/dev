import datetime
import pyspark.sql.functions as F
import sys
from pyspark.sql import SparkSession


def input_paths(path, date, depth):
    dt = datetime.datetime.strptime(date, '%Y-%m-%d')
    return [f"{path}/date={(dt-datetime.timedelta(days=x)).strftime('%Y-%m-%d')}/event_type=message" for x in range(depth)]


def main():
    date = sys.argv[1]
    depth = int(sys.argv[2])
    threshold = int(sys.argv[3])
    events_path = sys.argv[4]
    tags_verified_path = sys.argv[5]
    outputh_path = sys.argv[6]

    spark = SparkSession.builder.appName("TagsCandidates").getOrCreate()
    paths = input_paths(events_path, date, depth)
    messages = spark.read.parquet(*paths)
    all_tags = messages.where("event.message_channel_to is not null").selectExpr(["event.message_from as user", "explode(event.tags) as tag"]).groupBy("tag").agg(F.expr("count(distinct user) as suggested_count")).where(f"suggested_count >= {threshold}")
    verified_tags = spark.read.parquet(tags_verified_path)
    candidates = all_tags.join(verified_tags, "tag", "left_anti")

    candidates.write.mode("overwrite").parquet(f'{outputh_path}/date={date}')


if __name__ == "__main__":
    main()
