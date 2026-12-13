import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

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

def calc_total_km_per_cyclist(all_data_join_df):
    total_km_per_cyclist_df = (
        all_data_join_df
            .groupBy("cedula", "nombre", "provincia")
            .agg(F.sum("kilometros").alias("total"))
    )

    return total_km_per_cyclist_df

def calc_avg_km_per_cyclist(total_km_per_cyclist_df, total_days):
    avg_km_per_cyclist_df = (
        total_km_per_cyclist_df
            .withColumn("promedio", F.col("total") / total_days)
            .select("cedula", "nombre", "provincia", "promedio")
        )

    return avg_km_per_cyclist_df

def calc_total_km_per_province(all_data_join_df):
    total_km_per_province_df = (
        all_data_join_df.groupBy("provincia")
        .agg(F.sum("kilometros").alias("total_kilometros"))
        .select("provincia", "total_kilometros")
    )

    return total_km_per_province_df

def calc_total_km_per_day(all_data_join_df):
    total_km_per_day_df = (
        all_data_join_df.groupBy("fecha", "cedula", "nombre")
        .agg(F.sum("kilometros").alias("total_kilometros"))
    )

    return total_km_per_day_df


def get_top_from_df(data_frame, group_column, order_column, top_results):
    partition = Window.partitionBy(F.col(group_column)).orderBy(F.col(order_column).desc())
    return (data_frame
            .withColumn("posicion", F.row_number().over(partition))
            .filter(F.col("posicion") <= top_results))

# De los datos toma la fecha menor en donde alguien inicio y la fecha maxima donde alguien entreno.
# Esto nos da el periodo de tiempo (dias) sobre los cuales calcularemos el promedio para cada
# ciclista sin sesgar los datos.
def calc_data_total_days(all_data_join_df):
    dates_df = all_data_join_df.agg(F.min("fecha").alias("inicio"), F.max("fecha").alias("fin"))

    days = dates_df.select(F.datediff(dates_df.fin, dates_df.inicio).alias("dias")).first()["dias"]

    if days is None or days <= 0:
        days = 1

    return days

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

        all_data_join_df = join_data(cyclists_df, routes_df, activities_df).fillna(0, "kilometros")

        total_km_per_cyclist_df = calc_total_km_per_cyclist(all_data_join_df)
        avg_km_per_cyclist_df = calc_avg_km_per_cyclist(total_km_per_cyclist_df, calc_data_total_days(all_data_join_df))
    
        get_top_from_df(total_km_per_cyclist_df, "provincia", "total", 5).show(35, truncate=False)
        get_top_from_df(avg_km_per_cyclist_df, "provincia", "promedio", 5).show(35, truncate=False)


    finally:
        stop_spark_session(spark_session)

if __name__ == "__main__":
    init()