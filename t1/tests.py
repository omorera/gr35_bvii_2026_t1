"""
Pruebas unitarias de la Tarea #1 - Big Data.

Este módulo cubre:
  * Los esquemas (CICLISTA_SCHEMA, RUTA_SCHEMA, ACTIVIDAD_SCHEMA).
  * Las funciones de carga de CSV usando los archivos reales de data/.
  * Las funciones de carga con CSV pequeños temporales (casos borde).
  * La validación de argumentos (util/argument_validator.py).

Las pruebas de main.py están en test_main.py (ver la explicación allí).

Todas las pruebas que usan Spark reciben el fixture `spark_session`
definido en conftest.py (una sola sesión por módulo, porque iniciar
Spark es lento).
"""
import csv
import datetime
from pathlib import Path

import pytest
from pyspark.sql.types import (
    DateType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

import functions
from util import argument_validator


# Rutas construidas a partir de la ubicación de este archivo, así las
# pruebas funcionan sin importar desde qué carpeta se ejecute pytest.
DATA_DIR = Path(__file__).parent / "data"
CICLISTA_CSV = str(DATA_DIR / "ciclista.csv")
RUTA_CSV = str(DATA_DIR / "ruta.csv")
ACTIVIDAD_CSV = str(DATA_DIR / "actividad.csv")

# Esquemas esperados, escritos a mano (no importados) para que la prueba
# realmente compare contra lo que pide el enunciado.
ESQUEMA_CICLISTA_ESPERADO = StructType([
    StructField("cedula", LongType(), True),
    StructField("nombre", StringType(), True),
    StructField("provincia", StringType(), True),
])
ESQUEMA_RUTA_ESPERADO = StructType([
    StructField("codigo_ruta", LongType(), True),
    StructField("nombre_ruta", StringType(), True),
    StructField("kilometros", DoubleType(), True),
])
ESQUEMA_ACTIVIDAD_ESPERADO = StructType([
    StructField("codigo_ruta", LongType(), True),
    StructField("cedula", LongType(), True),
    StructField("fecha", DateType(), True),
])


def escribir_csv(tmp_path, nombre, contenido):
    """Crea un CSV temporal con el contenido dado y devuelve su ruta."""
    ruta = tmp_path / nombre
    ruta.write_text(contenido, encoding="utf-8")
    return str(ruta)


# =========================================================
# Schema tests
# =========================================================

def test_ciclista_schema_columnas_y_tipos():
    """CICLISTA_SCHEMA: cedula (long), nombre (string), provincia (string)."""
    assert functions.CICLISTA_SCHEMA == ESQUEMA_CICLISTA_ESPERADO


def test_ruta_schema_columnas_y_tipos():
    """RUTA_SCHEMA: codigo_ruta (long), nombre_ruta (string), kilometros (double)."""
    assert functions.RUTA_SCHEMA == ESQUEMA_RUTA_ESPERADO


def test_actividad_schema_columnas_y_tipos():
    """ACTIVIDAD_SCHEMA: codigo_ruta (long), cedula (long), fecha (date)."""
    assert functions.ACTIVIDAD_SCHEMA.fieldNames() == ["codigo_ruta", "cedula", "fecha"]
    assert functions.ACTIVIDAD_SCHEMA["codigo_ruta"].dataType == LongType()
    assert functions.ACTIVIDAD_SCHEMA["fecha"].dataType == DateType()
    # La cédula debe ser LongType, igual que en CICLISTA_SCHEMA.
    assert functions.ACTIVIDAD_SCHEMA["cedula"].dataType == LongType()


def test_cedula_tiene_el_mismo_tipo_en_ciclista_y_actividad():
    """La columna cedula se usa para el join: ambos esquemas deben coincidir."""
    tipo_ciclista = functions.CICLISTA_SCHEMA["cedula"].dataType
    tipo_actividad = functions.ACTIVIDAD_SCHEMA["cedula"].dataType
    assert tipo_ciclista == tipo_actividad


def test_codigo_ruta_tiene_el_mismo_tipo_en_ruta_y_actividad():
    """La columna codigo_ruta se usa para el join: ambos esquemas deben coincidir."""
    tipo_ruta = functions.RUTA_SCHEMA["codigo_ruta"].dataType
    tipo_actividad = functions.ACTIVIDAD_SCHEMA["codigo_ruta"].dataType
    assert tipo_ruta == tipo_actividad


# =========================================================
# Load function tests (archivos reales de data/)
# =========================================================

def test_load_csv_data_usa_el_esquema_recibido(spark_session):
    """load_csv_data aplica exactamente el esquema que se le pasa."""
    df = functions.load_csv_data(spark_session, RUTA_CSV, ESQUEMA_RUTA_ESPERADO)
    assert df.schema == ESQUEMA_RUTA_ESPERADO
    assert df.count() == 15


def test_load_cyclist_data_cantidad_y_esquema(spark_session):
    """ciclista.csv tiene 35 filas y se carga con CICLISTA_SCHEMA."""
    df = functions.load_cyclist_data(spark_session, CICLISTA_CSV)
    assert df.count() == 35
    assert df.schema == ESQUEMA_CICLISTA_ESPERADO


def test_load_cyclist_data_primera_fila_es_dato(spark_session):
    """No hay encabezado: la primera fila del archivo es un ciclista real."""
    primera = functions.load_cyclist_data(spark_session, CICLISTA_CSV).first()
    assert primera["cedula"] == 116988000
    assert primera["nombre"] == "Ana Brenes Porras"
    assert primera["provincia"] == "San José"


def test_load_cyclist_data_lee_tildes(spark_session):
    """Las tildes (UTF-8) se leen correctamente en provincias y nombres."""
    df = functions.load_cyclist_data(spark_session, CICLISTA_CSV)
    provincias = {fila["provincia"] for fila in df.select("provincia").collect()}
    assert provincias == {
        "San José", "Alajuela", "Cartago", "Heredia",
        "Guanacaste", "Puntarenas", "Limón",
    }
    nombres = [fila["nombre"] for fila in df.select("nombre").collect()]
    assert "Luis Jiménez Quesada" in nombres


def test_load_cyclist_data_sin_nulos(spark_session):
    """Con los datos reales ninguna columna queda en null (todo se parseó bien)."""
    df = functions.load_cyclist_data(spark_session, CICLISTA_CSV)
    assert df.dropna().count() == 35


def test_load_route_data_cantidad_y_esquema(spark_session):
    """ruta.csv tiene 15 filas y se carga con RUTA_SCHEMA."""
    df = functions.load_route_data(spark_session, RUTA_CSV)
    assert df.count() == 15
    assert df.schema == ESQUEMA_RUTA_ESPERADO


def test_load_route_data_primera_fila_y_kilometros_float(spark_session):
    """La primera fila es un dato y kilometros llega como float de Python."""
    primera = functions.load_route_data(spark_session, RUTA_CSV).first()
    assert primera["codigo_ruta"] == 101
    assert primera["nombre_ruta"] == "Circuito La Sabana"
    assert isinstance(primera["kilometros"], float)
    assert primera["kilometros"] == pytest.approx(5.20)


def test_load_route_data_codigos_unicos_y_tildes(spark_session):
    """Los códigos de ruta van de 101 a 115 sin repetirse y las tildes se leen bien."""
    df = functions.load_route_data(spark_session, RUTA_CSV)
    codigos = sorted(fila["codigo_ruta"] for fila in df.collect())
    assert codigos == list(range(101, 116))
    nombres = {fila["nombre_ruta"] for fila in df.collect()}
    assert "Ascenso al Volcán Irazú" in nombres
    assert "Limón - Cahuita" in nombres


def test_load_route_data_sin_nulos(spark_session):
    """Con los datos reales ninguna columna de rutas queda en null."""
    df = functions.load_route_data(spark_session, RUTA_CSV)
    assert df.dropna().count() == 15


def test_load_activity_data_cantidad(spark_session):
    """actividad.csv tiene 289 filas."""
    df = functions.load_activity_data(spark_session, ACTIVIDAD_CSV)
    assert df.count() == 289


def test_load_activity_data_esquema(spark_session):
    """El DataFrame de actividades tiene el esquema esperado (cedula long)."""
    df = functions.load_activity_data(spark_session, ACTIVIDAD_CSV)
    assert df.schema == ESQUEMA_ACTIVIDAD_ESPERADO


def test_load_activity_data_primera_fila_y_fecha_date(spark_session):
    """La primera fila es un dato y la fecha llega como datetime.date."""
    primera = functions.load_activity_data(spark_session, ACTIVIDAD_CSV).first()
    assert primera["codigo_ruta"] == 101
    assert primera["fecha"] == datetime.date(2026, 11, 1)
    assert isinstance(primera["fecha"], datetime.date)


def test_load_activity_data_todas_las_fechas_se_parsean(spark_session):
    """Ninguna fecha queda en null y todas están en noviembre de 2026."""
    df = functions.load_activity_data(spark_session, ACTIVIDAD_CSV)
    fechas = [fila["fecha"] for fila in df.select("fecha").collect()]
    assert None not in fechas
    assert min(fechas) == datetime.date(2026, 11, 1)
    assert max(fechas) == datetime.date(2026, 11, 30)


def test_actividades_se_unen_con_ciclistas_y_rutas(spark_session):
    """Cada actividad tiene su ciclista y su ruta: los joins no pierden filas."""
    ciclistas = functions.load_cyclist_data(spark_session, CICLISTA_CSV)
    rutas = functions.load_route_data(spark_session, RUTA_CSV)
    actividades = functions.load_activity_data(spark_session, ACTIVIDAD_CSV)

    unido = actividades.join(ciclistas, "cedula").join(rutas, "codigo_ruta")
    assert unido.count() == 289
    # Después del join la cédula debe seguir siendo numérica (long).
    assert unido.schema["cedula"].dataType == LongType()


# =========================================================
# Load function tests (CSV temporales, casos borde)
# =========================================================
# Spark lee los CSV en modo PERMISSIVE por defecto: si un campo no se
# puede convertir al tipo del esquema, ese campo queda en null en lugar
# de fallar.

def test_archivo_vacio_da_cero_filas(spark_session, tmp_path):
    """Un CSV vacío produce un DataFrame sin filas pero con el esquema correcto."""
    ruta = escribir_csv(tmp_path, "vacio.csv", "")
    df = functions.load_route_data(spark_session, ruta)
    assert df.count() == 0
    assert df.schema == ESQUEMA_RUTA_ESPERADO


def test_fecha_invalida_queda_null(spark_session, tmp_path):
    """Fechas con formato incorrecto, texto o vacías se convierten en null."""
    ruta = escribir_csv(
        tmp_path, "actividad.csv",
        "101,1,2026-11-05\n"
        "102,2,05/11/2026\n"
        "103,3,no-es-fecha\n"
        "104,4,\n",
    )
    filas = functions.load_activity_data(spark_session, ruta).orderBy("codigo_ruta").collect()
    assert [f["fecha"] for f in filas] == [datetime.date(2026, 11, 5), None, None, None]
    # El resto de la fila se conserva aunque la fecha sea inválida.
    assert [f["codigo_ruta"] for f in filas] == [101, 102, 103, 104]


def test_numero_no_numerico_queda_null(spark_session, tmp_path):
    """Valores no numéricos en columnas long/double se convierten en null."""
    ruta = escribir_csv(
        tmp_path, "ruta.csv",
        "abc,Ruta X,10.5\n"
        "201,Ruta Y,diez\n",
    )
    filas = functions.load_route_data(spark_session, ruta).collect()
    assert filas[0]["codigo_ruta"] is None
    assert filas[0]["kilometros"] == pytest.approx(10.5)
    assert filas[1]["codigo_ruta"] == 201
    assert filas[1]["kilometros"] is None


def test_cedula_no_numerica_queda_null_en_ciclista(spark_session, tmp_path):
    """Una cédula con letras no es válida: queda null en ciclistas."""
    ruta = escribir_csv(tmp_path, "ciclista.csv", "12AB,Pedro,Heredia\n")
    fila = functions.load_cyclist_data(spark_session, ruta).first()
    assert fila["cedula"] is None
    assert fila["nombre"] == "Pedro"


def test_cedula_no_numerica_queda_null_en_actividad(spark_session, tmp_path):
    """Igual que en ciclistas, una cédula con letras queda null en actividades."""
    ruta = escribir_csv(tmp_path, "actividad.csv", "101,12AB,2026-11-01\n")
    fila = functions.load_activity_data(spark_session, ruta).first()
    assert fila["cedula"] is None


def test_columna_extra_se_ignora(spark_session, tmp_path):
    """Si una fila trae más columnas que el esquema, las sobrantes se descartan."""
    ruta = escribir_csv(tmp_path, "ciclista.csv", "111,Ana,Cartago,EXTRA\n")
    df = functions.load_cyclist_data(spark_session, ruta)
    assert df.columns == ["cedula", "nombre", "provincia"]
    fila = df.first()
    assert (fila["cedula"], fila["nombre"], fila["provincia"]) == (111, "Ana", "Cartago")


def test_columna_faltante_queda_null(spark_session, tmp_path):
    """Si a una fila le faltan columnas, esas columnas quedan en null."""
    ruta = escribir_csv(tmp_path, "ciclista.csv", "222,Luis\n")
    fila = functions.load_cyclist_data(spark_session, ruta).first()
    assert fila["cedula"] == 222
    assert fila["nombre"] == "Luis"
    assert fila["provincia"] is None


# =========================================================
# Argument validator tests
# =========================================================

def test_validate_arguments_validos_retorna_none():
    """Con 3 archivos CSV existentes la validación pasa y no retorna nada."""
    assert argument_validator.validate_arguments(
        [CICLISTA_CSV, RUTA_CSV, ACTIVIDAD_CSV]
    ) is None


@pytest.mark.parametrize("args", [
    [],
    [CICLISTA_CSV, RUTA_CSV],
    [CICLISTA_CSV, RUTA_CSV, ACTIVIDAD_CSV, ACTIVIDAD_CSV],
], ids=["0-args", "2-args", "4-args"])
def test_validate_arguments_cantidad_incorrecta(args, capsys):
    """Si no son exactamente 3 argumentos, se imprime el uso y sale con código 1."""
    with pytest.raises(SystemExit) as salida:
        argument_validator.validate_arguments(args)
    assert salida.value.code == 1
    assert argument_validator.USAGE in capsys.readouterr().out


def test_validate_arguments_archivo_inexistente(tmp_path, capsys):
    """Un archivo que no existe provoca SystemExit(1) y un mensaje con la ruta."""
    no_existe = str(tmp_path / "no_existe.csv")
    with pytest.raises(SystemExit) as salida:
        argument_validator.validate_arguments([CICLISTA_CSV, no_existe, ACTIVIDAD_CSV])
    assert salida.value.code == 1
    assert no_existe in capsys.readouterr().out


def test_validate_arguments_directorio_no_es_archivo(capsys):
    """Una carpeta (aunque exista) no es un archivo válido."""
    with pytest.raises(SystemExit) as salida:
        argument_validator.validate_arguments([str(DATA_DIR), RUTA_CSV, ACTIVIDAD_CSV])
    assert salida.value.code == 1
    assert str(DATA_DIR) in capsys.readouterr().out


def test_validate_arguments_extension_no_csv(tmp_path, capsys):
    """Un archivo existente que no termina en .csv provoca SystemExit(1)."""
    txt = escribir_csv(tmp_path, "ciclista.txt", "1,Ana,Cartago\n")
    with pytest.raises(SystemExit) as salida:
        argument_validator.validate_arguments([txt, RUTA_CSV, ACTIVIDAD_CSV])
    assert salida.value.code == 1
    salida_texto = capsys.readouterr().out
    assert txt in salida_texto
    assert "csv" in salida_texto


def test_validate_arguments_acepta_extension_mayuscula(tmp_path):
    """La extensión .CSV en mayúscula también se acepta."""
    mayuscula = escribir_csv(tmp_path, "CICLISTA.CSV", "1,Ana,Cartago\n")
    assert argument_validator.validate_arguments(
        [mayuscula, RUTA_CSV, ACTIVIDAD_CSV]
    ) is None


# =========================================================
# join_data tests
# =========================================================
# NOTA: por ahora join_data vive en main.py. Si se mueve a
# functions/functions.py, basta con cambiar esta línea por:
#     from functions import join_data
from main import join_data  # noqa: E402

COLUMNAS_JOIN = [
    "cedula", "nombre", "provincia",
    "codigo_ruta", "fecha", "nombre_ruta", "kilometros",
]


def crear_dfs(spark_session, ciclistas, rutas, actividades):
    """Crea los 3 DataFrames en memoria con los esquemas oficiales."""
    return (
        spark_session.createDataFrame(ciclistas, functions.CICLISTA_SCHEMA),
        spark_session.createDataFrame(rutas, functions.RUTA_SCHEMA),
        spark_session.createDataFrame(actividades, functions.ACTIVIDAD_SCHEMA),
    )


DIA_1 = datetime.date(2026, 11, 1)
DIA_2 = datetime.date(2026, 11, 2)


def test_join_data_caso_basico(spark_session):
    """1 ciclista + 1 ruta + 1 actividad = 1 fila con todas las columnas en orden."""
    ciclistas, rutas, actividades = crear_dfs(
        spark_session,
        [(1, "Ana", "Cartago")],
        [(101, "Sabana", 5.2)],
        [(101, 1, DIA_1)],
    )
    df = join_data(ciclistas, rutas, actividades)

    assert df.columns == COLUMNAS_JOIN
    filas = df.collect()
    assert len(filas) == 1
    assert tuple(filas[0]) == (1, "Ana", "Cartago", 101, DIA_1, "Sabana", 5.2)


def test_join_data_ciclista_sin_actividades_se_conserva(spark_session):
    """Un ciclista sin actividades aparece con los datos de ruta/actividad en null."""
    ciclistas, rutas, actividades = crear_dfs(
        spark_session,
        [(1, "Ana", "Cartago"), (2, "Luis", "Heredia")],
        [(101, "Sabana", 5.2)],
        [(101, 1, DIA_1)],
    )
    filas = join_data(ciclistas, rutas, actividades).where("cedula = 2").collect()

    assert len(filas) == 1
    luis = filas[0]
    assert (luis["nombre"], luis["provincia"]) == ("Luis", "Heredia")
    for columna in ["codigo_ruta", "fecha", "nombre_ruta", "kilometros"]:
        assert luis[columna] is None


def test_join_data_actividades_repetidas_no_se_eliminan(spark_session):
    """La misma ruta, el mismo día y el mismo ciclista varias veces: se conservan todas."""
    ciclistas, rutas, actividades = crear_dfs(
        spark_session,
        [(1, "Ana", "Cartago")],
        [(101, "Sabana", 5.2)],
        [(101, 1, DIA_1), (101, 1, DIA_1), (101, 1, DIA_1)],
    )
    df = join_data(ciclistas, rutas, actividades)
    assert df.count() == 3


def test_join_data_ruta_inexistente_se_descarta(spark_session):
    """Una actividad con un codigo_ruta que no está en rutas no aparece."""
    ciclistas, rutas, actividades = crear_dfs(
        spark_session,
        [(1, "Ana", "Cartago")],
        [(101, "Sabana", 5.2)],
        [(101, 1, DIA_1), (999, 1, DIA_2)],
    )
    filas = join_data(ciclistas, rutas, actividades).collect()

    assert len(filas) == 1
    assert filas[0]["codigo_ruta"] == 101


def test_join_data_cedula_inexistente_se_descarta(spark_session):
    """Una actividad de una cédula que no está en ciclistas no aparece."""
    ciclistas, rutas, actividades = crear_dfs(
        spark_session,
        [(1, "Ana", "Cartago")],
        [(101, "Sabana", 5.2)],
        [(101, 1, DIA_1), (101, 777, DIA_2)],
    )
    filas = join_data(ciclistas, rutas, actividades).collect()

    assert [f["cedula"] for f in filas] == [1]
    assert filas[0]["fecha"] == DIA_1


def test_join_data_ruta_sin_actividades_no_aparece(spark_session):
    """Una ruta que nadie recorrió no aparece en el resultado."""
    ciclistas, rutas, actividades = crear_dfs(
        spark_session,
        [(1, "Ana", "Cartago")],
        [(101, "Sabana", 5.2), (102, "Escazú", 12.75)],
        [(101, 1, DIA_1)],
    )
    df = join_data(ciclistas, rutas, actividades)
    codigos = [f["codigo_ruta"] for f in df.collect()]
    assert codigos == [101]


def test_join_data_sin_actividades(spark_session):
    """Sin actividades, cada ciclista aparece una vez con nulls."""
    ciclistas, rutas, actividades = crear_dfs(
        spark_session,
        [(1, "Ana", "Cartago"), (2, "Luis", "Heredia")],
        [(101, "Sabana", 5.2)],
        [],
    )
    filas = join_data(ciclistas, rutas, actividades).orderBy("cedula").collect()

    assert [f["cedula"] for f in filas] == [1, 2]
    for fila in filas:
        assert fila["codigo_ruta"] is None
        assert fila["fecha"] is None
        assert fila["kilometros"] is None


def test_join_data_sin_ciclistas(spark_session):
    """Sin ciclistas el resultado está vacío (pero conserva las columnas)."""
    ciclistas, rutas, actividades = crear_dfs(
        spark_session,
        [],
        [(101, "Sabana", 5.2)],
        [(101, 1, DIA_1)],
    )
    df = join_data(ciclistas, rutas, actividades)
    assert df.count() == 0
    assert df.columns == COLUMNAS_JOIN


def test_join_data_con_datos_reales(spark_session):
    """Datos reales: 289 actividades + 3 ciclistas sin actividad = 292 filas."""
    df = join_data(
        functions.load_cyclist_data(spark_session, CICLISTA_CSV),
        functions.load_route_data(spark_session, RUTA_CSV),
        functions.load_activity_data(spark_session, ACTIVIDAD_CSV),
    )
    assert df.columns == COLUMNAS_JOIN
    assert df.count() == 292
    # Solo los 3 ciclistas sin actividades tienen fecha null.
    sin_fecha = df.where(df.fecha.isNull())
    assert sin_fecha.count() == 3
    assert sin_fecha.select("cedula").distinct().count() == 3


# =========================================================
# Aggregation tests (calc_*)
# =========================================================
# Estas pruebas parten de DataFrames intermedios construidos en memoria
# con el mismo esquema que produce join_data, sin depender de join_data
# (salvo las de datos reales).
# NOTA: por ahora estas funciones viven en main.py. Si se mueven a
# functions/functions.py, hay que cambiar este import.
from main import (  # noqa: E402
    calc_avg_km_per_cyclist,
    calc_data_total_days,
    calc_total_km_per_cyclist,
    calc_total_km_per_day,
    calc_total_km_per_province,
    get_top_from_df,
)

ESQUEMA_JOIN = StructType([
    StructField("cedula", LongType(), True),
    StructField("nombre", StringType(), True),
    StructField("provincia", StringType(), True),
    StructField("codigo_ruta", LongType(), True),
    StructField("fecha", DateType(), True),
    StructField("nombre_ruta", StringType(), True),
    StructField("kilometros", DoubleType(), True),
])

# Esquema intermedio: total de km por ciclista (salida de calc_total_km_per_cyclist).
ESQUEMA_TOTALES = StructType([
    StructField("cedula", LongType(), True),
    StructField("nombre", StringType(), True),
    StructField("provincia", StringType(), True),
    StructField("total", DoubleType(), True),
])

# Esquema intermedio: promedio diario por ciclista (salida de calc_avg_km_per_cyclist).
ESQUEMA_PROMEDIOS = StructType([
    StructField("cedula", LongType(), True),
    StructField("nombre", StringType(), True),
    StructField("provincia", StringType(), True),
    StructField("promedio", DoubleType(), True),
])


def crear_join_df(spark_session, filas):
    """Crea un DataFrame con la forma del resultado de join_data.

    Cada fila es: (cedula, nombre, provincia, codigo_ruta, fecha, nombre_ruta, kilometros).
    """
    return spark_session.createDataFrame(filas, ESQUEMA_JOIN)


def dia(numero):
    """Devuelve la fecha del día `numero` de noviembre de 2026."""
    return datetime.date(2026, 11, numero)


def a_diccionario(df, clave, valor="total"):
    """Convierte un DataFrame en {clave: valor} para comparar fácilmente."""
    return {fila[clave]: fila[valor] for fila in df.collect()}


def unir_datos_reales(spark_session):
    """Carga los 3 CSV reales, los une y rellena kilometros null con 0 (igual que init)."""
    return join_data(
        functions.load_cyclist_data(spark_session, CICLISTA_CSV),
        functions.load_route_data(spark_session, RUTA_CSV),
        functions.load_activity_data(spark_session, ACTIVIDAD_CSV),
    ).fillna(0, "kilometros")


def totales_de_referencia():
    """Calcula en Python puro (sin Spark) el total de km por ciclista desde los CSV.

    Devuelve {cedula: (nombre, provincia, total)}.
    """
    with open(RUTA_CSV, encoding="utf-8", newline="") as archivo:
        km_ruta = {int(codigo): float(km) for codigo, _, km in csv.reader(archivo)}
    with open(CICLISTA_CSV, encoding="utf-8", newline="") as archivo:
        ciclistas = {int(c): (n, p) for c, n, p in csv.reader(archivo)}
    totales = {cedula: 0.0 for cedula in ciclistas}
    with open(ACTIVIDAD_CSV, encoding="utf-8", newline="") as archivo:
        for codigo, cedula, _ in csv.reader(archivo):
            totales[int(cedula)] += km_ruta[int(codigo)]
    return {c: (n, p, totales[c]) for c, (n, p) in ciclistas.items()}


# ---------- calc_data_total_days ----------

def test_total_days_periodo_normal(spark_session):
    """Tres fechas entre el día 1 y el 11: el periodo es la diferencia simple, 10 días."""
    df = crear_join_df(spark_session, [
        (1, "Ana", "Cartago", 101, dia(1), "Sabana", 5.0),
        (1, "Ana", "Cartago", 101, dia(5), "Sabana", 5.0),
        (2, "Luis", "Heredia", 101, dia(11), "Sabana", 5.0),
    ])
    dias = calc_data_total_days(df)
    assert dias == 10
    assert isinstance(dias, int)


def test_total_days_todas_el_mismo_dia_da_1(spark_session):
    """Si todas las actividades son del mismo día (diferencia 0), devuelve 1."""
    df = crear_join_df(spark_session, [
        (1, "Ana", "Cartago", 101, dia(3), "Sabana", 5.0),
        (2, "Luis", "Heredia", 102, dia(3), "Escazú", 12.0),
    ])
    assert calc_data_total_days(df) == 1


def test_total_days_sin_fechas_da_1(spark_session):
    """Si solo hay ciclistas sin actividades (fecha null), devuelve 1."""
    df = crear_join_df(spark_session, [
        (1, "Ana", "Cartago", None, None, None, 0.0),
    ])
    assert calc_data_total_days(df) == 1


def test_total_days_dataframe_vacio_da_1(spark_session):
    """Un DataFrame vacío devuelve 1 (evita dividir entre 0 o None)."""
    assert calc_data_total_days(crear_join_df(spark_session, [])) == 1


def test_total_days_ignora_fechas_null(spark_session):
    """Las filas con fecha null no afectan el mínimo ni el máximo."""
    df = crear_join_df(spark_session, [
        (1, "Ana", "Cartago", 101, dia(2), "Sabana", 5.0),
        (2, "Luis", "Heredia", None, None, None, 0.0),
        (1, "Ana", "Cartago", 101, dia(9), "Sabana", 5.0),
    ])
    assert calc_data_total_days(df) == 7


# ---------- calc_total_km_per_cyclist ----------

def test_total_por_ciclista_columnas(spark_session):
    """El resultado tiene las columnas cedula, nombre, provincia y total."""
    df = crear_join_df(spark_session, [
        (1, "Ana", "Cartago", 101, dia(1), "Sabana", 5.0),
    ])
    assert calc_total_km_per_cyclist(df).columns == ["cedula", "nombre", "provincia", "total"]


def test_total_por_ciclista_suma_salidas_repetidas(spark_session):
    """Suma todas las salidas, incluso la misma ruta varias veces el mismo día."""
    df = crear_join_df(spark_session, [
        (1, "Ana", "Cartago", 101, dia(1), "Sabana", 5.5),
        (1, "Ana", "Cartago", 101, dia(1), "Sabana", 5.5),
        (1, "Ana", "Cartago", 102, dia(4), "Escazú", 12.25),
        (2, "Luis", "Heredia", 103, dia(2), "Irazú", 31.4),
    ])
    totales = a_diccionario(calc_total_km_per_cyclist(df), "cedula")
    assert totales == {1: pytest.approx(23.25), 2: pytest.approx(31.4)}


def test_total_por_ciclista_una_fila_por_ciclista_con_su_provincia(spark_session):
    """Una fila por ciclista con su provincia; dos ciclistas de la misma provincia no se mezclan."""
    df = crear_join_df(spark_session, [
        (1, "Ana", "Cartago", 101, dia(1), "Sabana", 5.0),
        (1, "Ana", "Cartago", 102, dia(2), "Escazú", 12.5),
        (2, "Eva", "Cartago", 101, dia(1), "Sabana", 5.0),
        (3, "Luis", "Heredia", 103, dia(3), "Irazú", 31.4),
    ])
    resultado = calc_total_km_per_cyclist(df)

    assert resultado.count() == 3
    assert a_diccionario(resultado, "cedula", "provincia") == {
        1: "Cartago", 2: "Cartago", 3: "Heredia",
    }
    assert a_diccionario(resultado, "cedula") == {
        1: pytest.approx(17.5), 2: pytest.approx(5.0), 3: pytest.approx(31.4),
    }


def test_total_por_ciclista_sin_actividades_queda_en_cero(spark_session):
    """Un ciclista sin actividades (km en 0 tras fillna) conserva su provincia y total 0."""
    df = crear_join_df(spark_session, [
        (1, "Ana", "Cartago", 101, dia(1), "Sabana", 5.0),
        (2, "Luis", "Heredia", None, None, None, 0.0),
    ])
    fila = calc_total_km_per_cyclist(df).where("cedula = 2").collect()
    assert len(fila) == 1
    assert (fila[0]["nombre"], fila[0]["provincia"], fila[0]["total"]) == ("Luis", "Heredia", 0)


# ---------- calc_avg_km_per_cyclist ----------
# Parten de un DataFrame de totales por ciclista ya construido.

def crear_totales_df(spark_session, filas):
    """Crea un DataFrame de totales por ciclista: (cedula, nombre, provincia, total)."""
    return spark_session.createDataFrame(filas, ESQUEMA_TOTALES)


def test_promedio_columnas_exactas(spark_session):
    """La salida tiene exactamente cedula, nombre, provincia y promedio (sin total)."""
    totales = crear_totales_df(spark_session, [(1, "Ana", "Cartago", 10.0)])
    assert calc_avg_km_per_cyclist(totales, 5).columns == [
        "cedula", "nombre", "provincia", "promedio",
    ]


def test_promedio_es_total_entre_dias(spark_session):
    """promedio = total / total_days para cada ciclista, conservando su provincia."""
    totales = crear_totales_df(spark_session, [
        (1, "Ana", "Cartago", 23.25),
        (2, "Luis", "Heredia", 31.4),
    ])
    resultado = calc_avg_km_per_cyclist(totales, 29)
    assert resultado.count() == 2
    assert a_diccionario(resultado, "cedula", "promedio") == {
        1: pytest.approx(23.25 / 29), 2: pytest.approx(31.4 / 29),
    }
    assert a_diccionario(resultado, "cedula", "provincia") == {1: "Cartago", 2: "Heredia"}


def test_promedio_con_un_dia_es_igual_al_total(spark_session):
    """Con total_days = 1 el promedio es igual al total."""
    totales = crear_totales_df(spark_session, [(1, "Ana", "Cartago", 12.75)])
    fila = calc_avg_km_per_cyclist(totales, 1).first()
    assert fila["promedio"] == pytest.approx(12.75)


def test_promedio_ciclista_con_cero_km(spark_session):
    """Un ciclista con total 0 tiene promedio 0 y conserva su provincia."""
    totales = crear_totales_df(spark_session, [
        (1, "Ana", "Cartago", 10.0),
        (2, "Luis", "Heredia", 0.0),
    ])
    fila = calc_avg_km_per_cyclist(totales, 10).where("cedula = 2").first()
    assert (fila["nombre"], fila["provincia"], fila["promedio"]) == ("Luis", "Heredia", 0)


# ---------- calc_total_km_per_province ----------

def test_km_por_provincia(spark_session):
    """Suma los km de todos los ciclistas de cada provincia; una provincia con 0 km queda en 0."""
    df = crear_join_df(spark_session, [
        (1, "Ana", "Cartago", 101, dia(1), "Sabana", 5.0),
        (2, "Eva", "Cartago", 102, dia(2), "Escazú", 12.5),
        (2, "Eva", "Cartago", 101, dia(3), "Sabana", 5.0),
        (3, "Luis", "Heredia", 103, dia(1), "Irazú", 31.4),
        (4, "Rosa", "Limón", None, None, None, 0.0),
    ])
    resultado = calc_total_km_per_province(df)

    assert resultado.columns == ["provincia", "total_kilometros"]
    totales = a_diccionario(resultado, "provincia", "total_kilometros")
    assert totales == {
        "Cartago": pytest.approx(22.5),
        "Heredia": pytest.approx(31.4),
        "Limón": 0,
    }


# ---------- calc_total_km_per_day ----------

def test_km_por_dia_agrupa_por_ciclista_y_fecha(spark_session):
    """Mismo ciclista y día se suman; días distintos y ciclistas distintos quedan separados."""
    df = crear_join_df(spark_session, [
        (1, "Ana", "Cartago", 101, dia(1), "Sabana", 5.0),
        (1, "Ana", "Cartago", 102, dia(1), "Escazú", 12.5),  # mismo día: se suma
        (1, "Ana", "Cartago", 101, dia(2), "Sabana", 5.0),   # otro día
        (2, "Luis", "Heredia", 101, dia(1), "Sabana", 5.0),  # otro ciclista, mismo día
    ])
    resultado = calc_total_km_per_day(df)

    assert resultado.columns == ["fecha", "cedula", "nombre", "total_kilometros"]
    totales = {
        (fila["cedula"], fila["fecha"]): fila["total_kilometros"]
        for fila in resultado.collect()
    }
    assert totales == {
        (1, dia(1)): pytest.approx(17.5),
        (1, dia(2)): pytest.approx(5.0),
        (2, dia(1)): pytest.approx(5.0),
    }


# ---------- Agregaciones con datos reales ----------

def test_agregaciones_con_datos_reales(spark_session):
    """Datos reales: 29 días, 35 ciclistas con su provincia y totales iguales a la referencia en Python."""
    unido = unir_datos_reales(spark_session)
    referencia = totales_de_referencia()

    dias = calc_data_total_days(unido)
    assert dias == 29

    totales = calc_total_km_per_cyclist(unido)
    filas = totales.collect()
    assert len(filas) == 35
    assert {f["cedula"] for f in filas} == set(referencia)
    for fila in filas:
        nombre, provincia, total = referencia[fila["cedula"]]
        assert fila["nombre"] == nombre
        assert fila["provincia"] == provincia
        assert fila["total"] == pytest.approx(total)

    promedios = a_diccionario(calc_avg_km_per_cyclist(totales, dias), "cedula", "promedio")
    assert promedios == {c: pytest.approx(r[2] / 29) for c, r in referencia.items()}

    # Por provincia aparecen las 7 provincias y la suma cuadra con la referencia.
    provincias = calc_total_km_per_province(unido).collect()
    assert len(provincias) == 7
    assert sum(f["total_kilometros"] for f in provincias) == pytest.approx(
        sum(r[2] for r in referencia.values()))


# =========================================================
# Ranking tests (get_top_from_df)
# =========================================================
# get_top_from_df numera las filas de cada grupo (provincia) de mayor a
# menor según la columna de orden (posicion = 1, 2, 3...) y se queda con
# las primeras N. Las pruebas parten de DataFrames de totales/promedios
# ya construidos.

def crear_promedios_df(spark_session, filas):
    """Crea un DataFrame de promedios por ciclista: (cedula, nombre, provincia, promedio)."""
    return spark_session.createDataFrame(filas, ESQUEMA_PROMEDIOS)


def ranking_por_provincia(df, columna_persona="nombre"):
    """Devuelve {provincia: [personas ordenadas por posicion]}."""
    ranking = {}
    for fila in df.orderBy("provincia", "posicion").collect():
        ranking.setdefault(fila["provincia"], []).append(fila[columna_persona])
    return ranking


def posiciones_por_provincia(df):
    """Devuelve {provincia: [posiciones en orden]}."""
    return ranking_por_provincia(df, "posicion")


# Totales de ejemplo: Cartago tiene 4 ciclistas, Heredia 2 y Limón 1.
TOTALES_EJEMPLO = [
    (1, "Ana", "Cartago", 50.0),
    (2, "Eva", "Cartago", 80.0),
    (3, "Leo", "Cartago", 20.0),
    (4, "Sol", "Cartago", 65.0),
    (5, "Luis", "Heredia", 30.0),
    (6, "Mar", "Heredia", 90.0),
    (7, "Rosa", "Limón", 10.0),
]


def test_top_por_total_personas_orden_y_posiciones(spark_session):
    """Top 2 por total: las personas correctas, de mayor a menor, con posicion 1..N por provincia."""
    totales = crear_totales_df(spark_session, TOTALES_EJEMPLO)
    top = get_top_from_df(totales, "provincia", "total", 2)

    assert ranking_por_provincia(top) == {
        "Cartago": ["Eva", "Sol"],
        "Heredia": ["Mar", "Luis"],
        "Limón": ["Rosa"],
    }
    assert posiciones_por_provincia(top) == {
        "Cartago": [1, 2], "Heredia": [1, 2], "Limón": [1],
    }


def test_top_por_promedio(spark_session):
    """La misma función ordena por promedio cuando se le indica esa columna."""
    promedios = crear_promedios_df(spark_session, [
        (1, "Ana", "Cartago", 1.5),
        (2, "Eva", "Cartago", 3.25),
        (3, "Leo", "Cartago", 2.0),
        (5, "Luis", "Heredia", 0.5),
        (6, "Mar", "Heredia", 4.0),
    ])
    top = get_top_from_df(promedios, "provincia", "promedio", 2)
    assert ranking_por_provincia(top) == {
        "Cartago": ["Eva", "Leo"],
        "Heredia": ["Mar", "Luis"],
    }


def test_top_corta_grupos_grandes_y_conserva_grupos_pequenos(spark_session):
    """Con N = 3: Cartago (4 ciclistas) se corta a 3; Heredia (2) y Limón (1) quedan completos."""
    totales = crear_totales_df(spark_session, TOTALES_EJEMPLO)
    top = get_top_from_df(totales, "provincia", "total", 3)

    conteo = {f["provincia"]: f["count"] for f in top.groupBy("provincia").count().collect()}
    assert conteo == {"Cartago": 3, "Heredia": 2, "Limón": 1}
    # Leo (el de menor total en Cartago) es el que queda fuera.
    assert "Leo" not in [f["nombre"] for f in top.collect()]


def test_top_n_mayor_que_todos_los_grupos_devuelve_todo(spark_session):
    """Si N es mayor que cualquier grupo, se devuelven todas las filas."""
    totales = crear_totales_df(spark_session, TOTALES_EJEMPLO)
    top = get_top_from_df(totales, "provincia", "total", 100)
    assert top.count() == len(TOTALES_EJEMPLO)


def test_top_cero_no_devuelve_filas(spark_session):
    """Con N = 0 el resultado está vacío."""
    totales = crear_totales_df(spark_session, TOTALES_EJEMPLO)
    assert get_top_from_df(totales, "provincia", "total", 0).count() == 0


def test_top_dataframe_vacio(spark_session):
    """Un DataFrame vacío da un resultado vacío con sus columnas más posicion."""
    vacio = crear_totales_df(spark_session, [])
    top = get_top_from_df(vacio, "provincia", "total", 5)
    assert top.count() == 0
    assert top.columns == ["cedula", "nombre", "provincia", "total", "posicion"]


def test_top_empates_dan_posiciones_distintas(spark_session):
    """Con empates, row_number da posiciones 1..k sin repetir; no se asume quién va primero."""
    totales = crear_totales_df(spark_session, [
        (1, "Ana", "Cartago", 40.0),
        (2, "Eva", "Cartago", 40.0),
        (3, "Leo", "Cartago", 40.0),
        (4, "Sol", "Cartago", 99.0),
        (5, "Paz", "Cartago", 10.0),
    ])
    filas = get_top_from_df(totales, "provincia", "total", 4).orderBy("posicion").collect()

    assert [f["posicion"] for f in filas] == [1, 2, 3, 4]
    assert filas[0]["nombre"] == "Sol"
    # Los empatados ocupan las posiciones 2, 3 y 4 en algún orden.
    assert {f["nombre"] for f in filas[1:]} == {"Ana", "Eva", "Leo"}


def test_top_empate_en_el_corte_deja_solo_n(spark_session):
    """Si el empate cae en el corte, solo entran N filas y todas son de los empatados."""
    totales = crear_totales_df(spark_session, [
        (1, "Ana", "Cartago", 40.0),
        (2, "Eva", "Cartago", 40.0),
        (3, "Leo", "Cartago", 40.0),
    ])
    filas = get_top_from_df(totales, "provincia", "total", 2).collect()
    assert sorted(f["posicion"] for f in filas) == [1, 2]
    assert {f["nombre"] for f in filas} <= {"Ana", "Eva", "Leo"}


def test_top_ciclistas_con_cero_km_aparecen_al_final(spark_session):
    """Si la provincia tiene menos de N con km > 0, los de 0 km aparecen al final."""
    totales = crear_totales_df(spark_session, [
        (1, "Ana", "Limón", 0.0),
        (2, "Eva", "Limón", 216.55),
    ])
    top = get_top_from_df(totales, "provincia", "total", 5)
    assert ranking_por_provincia(top) == {"Limón": ["Eva", "Ana"]}


def test_top_no_modifica_la_entrada_y_agrega_posicion(spark_session):
    """La entrada no cambia y la salida tiene sus mismas columnas más posicion."""
    totales = crear_totales_df(spark_session, TOTALES_EJEMPLO)
    columnas_antes = list(totales.columns)
    filas_antes = sorted(totales.collect())

    top = get_top_from_df(totales, "provincia", "total", 1)

    assert totales.columns == columnas_antes
    assert sorted(totales.collect()) == filas_antes
    assert top.columns == columnas_antes + ["posicion"]


# ---------- Rankings con datos reales ----------

def top_de_referencia(n):
    """Top N por total de cada provincia, calculado en Python puro desde los CSV."""
    por_provincia = {}
    for cedula, (_, provincia, total) in totales_de_referencia().items():
        por_provincia.setdefault(provincia, []).append((total, cedula))
    return {
        provincia: [cedula for _, cedula in sorted(lista, reverse=True)[:n]]
        for provincia, lista in por_provincia.items()
    }


def test_top5_por_total_con_datos_reales(spark_session):
    """Top 5 por total: min(5, ciclistas) filas por provincia y mismas personas que la referencia."""
    totales = calc_total_km_per_cyclist(unir_datos_reales(spark_session))
    top = get_top_from_df(totales, "provincia", "total", 5)

    esperado = top_de_referencia(5)
    assert ranking_por_provincia(top, "cedula") == esperado
    # San José 8, Alajuela 7, Cartago 6, Heredia 5 -> 5 cada una;
    # Guanacaste 4, Puntarenas 3, Limón 2 -> todos.
    conteo = {p: len(c) for p, c in ranking_por_provincia(top, "cedula").items()}
    assert conteo == {
        "San José": 5, "Alajuela": 5, "Cartago": 5, "Heredia": 5,
        "Guanacaste": 4, "Puntarenas": 3, "Limón": 2,
    }
    assert top.count() == 29


def test_ranking_por_total_y_por_promedio_coinciden_con_datos_reales(spark_session):
    """Con la estrategia de período común (opción A), ambos rankings dan las mismas personas en el mismo orden."""
    unido = unir_datos_reales(spark_session)
    totales = calc_total_km_per_cyclist(unido)
    promedios = calc_avg_km_per_cyclist(totales, calc_data_total_days(unido))

    top_total = get_top_from_df(totales, "provincia", "total", 5)
    top_promedio = get_top_from_df(promedios, "provincia", "promedio", 5)

    assert ranking_por_provincia(top_total, "cedula") == ranking_por_provincia(top_promedio, "cedula")
