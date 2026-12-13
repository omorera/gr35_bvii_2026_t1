import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import functions
from util import argument_validator



def create_spark_session():
    spark = SparkSession.builder \
    .appName("Tarea1") \
    .master("local[*]") \
    .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    return spark

def stop_spark_session(spark_session):
    if spark_session is not None:
        spark_session.stop()

def join_data(cyclists_df, routes_df, activities_df):
    route_activity_join_df = activities_df.join(routes_df, on="codigo_ruta", how="inner")

    all_data_join = cyclists_df.join(route_activity_join_df, on="cedula", how="left")

    return all_data_join

def init():
    argument_list = sys.argv
    argument_validator.validate_arguments(argument_list[1:])

    cyclist_csv_file = argument_list[1]
    routes_csv_file = argument_list[2]
    activity_csv_file = argument_list[3]

    spark_session = None
    
    try:
        spark_session = create_spark_session()
    
        cyclists_df = functions.load_cyclist_data(spark_session, cyclist_csv_file)
        routes_df = functions.load_route_data(spark_session, routes_csv_file)
        activities_df = functions.load_activity_data(spark_session, activity_csv_file)

        # cyclists_df.show(10, truncate=False)
        # routes_df.show(10, truncate=False)    
        # activities_df.show(10, truncate=False)

        all_data = join_data(cyclists_df, routes_df, activities_df)

        total_km_per_cyclist = all_data.groupBy("cedula", "nombre").agg(F.sum("kilometros").alias("total"))

        total_km_per_cyclist.show()
        
        dates_df = all_data.agg(F.min("fecha").alias("inicio"), F.max("fecha").alias("fin"))
        
        days = dates_df.select(F.datediff(dates_df.fin, dates_df.inicio).alias("dias")).first()["dias"]

        print(days)
    finally:
        stop_spark_session(spark_session)

if __name__ == "__main__":
    init()