import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.window import Window 
import pyspark.sql.functions as F
from datetime import datetime, timedelta


spark = SparkSession.builder \
                    .master("local") \
                    .appName("Learning DataFrames") \
                    .getOrCreate()

date = '2022-05-31'
depth = 1

def input_paths(date, depth) -> list[str]:
    local_date = datetime.strptime(date, '%Y-%m-%d')
    data_path = []
    for day in range(depth):
        curr_date = local_date - timedelta(days=day)
        data_path.append(f'/user/ilinykhae/data/events/date={str(curr_date.date())}/event_type=message')
    return data_path

