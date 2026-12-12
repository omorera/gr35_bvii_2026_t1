import os
import sys

from pyspark.sql import SparkSession
import functions
from util import argument_validator


def create_spark_session():
    spark = SparkSession.builder \
    .appName("Tarea1") \
    .master("local[*]") \
    .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    return spark

def init():
    argument_list = sys.argv
    argument_validator.validate_arguments(argument_list[1:])

    cyclist_csv_file = argument_list[1]
    routes_csv_file = argument_list[2]
    activity_csv_file = argument_list[3]

    spark_session = create_spark_session()

    cyclists_df = functions.load_cyclist_data(spark_session, cyclist_csv_file)
    routes_df = functions.load_route_data(spark_session, routes_csv_file)
    activities_df = functions.load_activity_data(spark_session, activity_csv_file)

    cyclists_df.show(10, truncate=False)
    routes_df.show(10, truncate=False)    
    activities_df.show(10, truncate=False)

    spark_session.stop()

if __name__ == "__main__":
    init()