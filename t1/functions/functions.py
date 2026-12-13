from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    StructType, StructField,
    LongType, StringType, DoubleType, DateType,
)

CICLISTA_SCHEMA = StructType([
    StructField("cedula",    LongType(),   True),
    StructField("nombre",    StringType(), True),
    StructField("provincia", StringType(), True),
])

RUTA_SCHEMA = StructType([
    StructField("codigo_ruta", LongType(),   True),
    StructField("nombre_ruta", StringType(), True),
    StructField("kilometros", DoubleType(), True),
])

ACTIVIDAD_SCHEMA = StructType([
    StructField("codigo_ruta", LongType(),   True),
    StructField("cedula", LongType(), True),
    StructField("fecha", DateType(), True),
])

def load_csv_data(spark_session, file_path, schema):
    return spark_session.read.csv(
        file_path,
        schema = schema,
        header = False,
        dateFormat="yyyy-MM-dd",
        encoding="UTF-8",
    )

def load_activity_data(spark_session, file_path):
    return load_csv_data(spark_session, file_path, ACTIVIDAD_SCHEMA)

def load_route_data(spark_session, file_path):
    return load_csv_data(spark_session, file_path, RUTA_SCHEMA)

def load_cyclist_data(spark_session, file_path):
    return load_csv_data(spark_session, file_path, CICLISTA_SCHEMA)