from pyspark.sql import SparkSession


def compare_df(example_df, test_df) -> bool:
    if sorted(example_df.columns) == sorted(test_df.columns) and example_df.count() == test_df.count():
        return True
    else:
        return False
