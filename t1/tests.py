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
