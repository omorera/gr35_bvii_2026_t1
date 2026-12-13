"""
Pruebas de main.py.

¿Por qué en un archivo aparte (y no en tests.py)?
  init() llama a spark_session.stop() al final. Como
  SparkSession.builder.getOrCreate() devuelve la sesión que ya esté
  activa, init() reutilizaría (y detendría) la sesión del fixture
  `spark_session` de conftest.py, y las pruebas que corran después en el
  mismo módulo fallarían con una sesión detenida.

  Por eso estas pruebas NO usan el fixture: viven en su propio módulo y
  cada una trabaja con la sesión que crea main.py. El fixture de
  conftest.py tiene scope="module", así que la sesión de tests.py se crea
  y se detiene dentro de ese otro módulo, sin interferir con este.
"""
import runpy
import sys
from pathlib import Path

import pytest
from pyspark import SparkContext
from pyspark.sql import SparkSession

import main


BASE_DIR = Path(__file__).parent
DATA_DIR = BASE_DIR / "data"
ARGS_VALIDOS = [
    str(DATA_DIR / "ciclista.csv"),
    str(DATA_DIR / "ruta.csv"),
    str(DATA_DIR / "actividad.csv"),
]


def detener_sesion_activa():
    """Detiene cualquier sesión de Spark que haya quedado activa."""
    activa = SparkSession.getActiveSession()
    if activa is not None:
        activa.stop()


# =========================================================
# create_spark_session tests
# =========================================================

def test_create_spark_session_crea_sesion_tarea1():
    """create_spark_session devuelve una sesión activa llamada 'Tarea1'."""
    # Partimos de cero para que getOrCreate no reutilice otra sesión.
    detener_sesion_activa()

    spark = main.create_spark_session()
    try:
        assert isinstance(spark, SparkSession)
        assert spark.sparkContext.appName == "Tarea1"
        assert spark.conf.get("spark.app.name") == "Tarea1"
        assert spark.sparkContext.master.startswith("local")
        assert SparkSession.getActiveSession() is spark
    finally:
        spark.stop()


# =========================================================
# stop_spark_session tests
# =========================================================

def test_stop_spark_session_con_none_no_falla():
    """Con None no hace nada (caso en que Spark nunca se llegó a crear)."""
    assert main.stop_spark_session(None) is None


def test_stop_spark_session_detiene_una_sesion_real():
    """Con una sesión real, la detiene: ya no queda sesión ni SparkContext activo."""
    detener_sesion_activa()
    spark = main.create_spark_session()
    assert SparkSession.getActiveSession() is spark

    main.stop_spark_session(spark)

    assert SparkSession.getActiveSession() is None
    assert SparkContext._active_spark_context is None


# =========================================================
# init tests
# =========================================================

def test_init_detiene_spark_aunque_falle_la_carga(monkeypatch):
    """Si algo falla después de crear Spark, el error se propaga y el finally detiene la sesión."""
    detener_sesion_activa()

    sesiones = []
    original = main.create_spark_session

    def crear_y_guardar():
        spark = original()
        sesiones.append(spark)
        return spark

    def carga_que_falla(spark_session, file_path):
        raise RuntimeError("fallo simulado al cargar ciclistas")

    monkeypatch.setattr(main, "create_spark_session", crear_y_guardar)
    monkeypatch.setattr(main.functions, "load_cyclist_data", carga_que_falla)
    monkeypatch.setattr(sys, "argv", ["main.py", *ARGS_VALIDOS])

    with pytest.raises(RuntimeError, match="fallo simulado"):
        main.init()

    # Spark sí se creó, pero quedó detenido gracias al try/finally.
    assert len(sesiones) == 1
    assert SparkSession.getActiveSession() is None
    assert SparkContext._active_spark_context is None


def test_init_si_falla_crear_spark_no_intenta_detener_nada(monkeypatch):
    """Si create_spark_session falla, stop_spark_session recibe None y el error se propaga."""
    recibidos = []

    def crear_que_falla():
        raise RuntimeError("no se pudo crear Spark")

    monkeypatch.setattr(main, "create_spark_session", crear_que_falla)
    monkeypatch.setattr(main, "stop_spark_session", recibidos.append)
    monkeypatch.setattr(sys, "argv", ["main.py", *ARGS_VALIDOS])

    with pytest.raises(RuntimeError, match="no se pudo crear Spark"):
        main.init()

    assert recibidos == [None]


def test_init_con_argumentos_invalidos_no_crea_spark(monkeypatch, capsys):
    """Si los argumentos son inválidos, init() sale con código 1 antes de crear Spark."""
    llamadas = []
    monkeypatch.setattr(main, "create_spark_session", lambda: llamadas.append(1))
    monkeypatch.setattr(sys, "argv", ["main.py", "solo_un_argumento.csv"])

    with pytest.raises(SystemExit) as salida:
        main.init()

    assert salida.value.code == 1
    assert llamadas == []
    assert "Uso:" in capsys.readouterr().out


def test_ejecutar_main_como_script_valida_argumentos(monkeypatch, capsys):
    """Ejecutar main.py como script llama a init() (bloque __main__)."""
    # Sin argumentos: init() valida y termina antes de iniciar Spark.
    monkeypatch.setattr(sys, "argv", ["main.py"])
    with pytest.raises(SystemExit) as salida:
        runpy.run_path(str(BASE_DIR / "main.py"), run_name="__main__")
    assert salida.value.code == 1
    assert "Uso:" in capsys.readouterr().out


def test_init_end_to_end_con_datos_reales(monkeypatch, capsys):
    """init() carga los CSV, imprime los rankings top 5 por total y por promedio y detiene Spark."""
    detener_sesion_activa()

    # Envolvemos create_spark_session para guardar la sesión que usa init().
    sesiones = []
    original = main.create_spark_session

    def crear_y_guardar():
        spark = original()
        sesiones.append(spark)
        return spark

    monkeypatch.setattr(main, "create_spark_session", crear_y_guardar)
    monkeypatch.setattr(sys, "argv", ["main.py", *ARGS_VALIDOS])

    main.init()

    salida = capsys.readouterr().out
    # Se imprimieron dos rankings: uno por total y otro por promedio.
    # Cada tabla tiene una línea de encabezado con sus columnas.
    encabezados = [linea for linea in salida.splitlines() if "posicion" in linea]
    assert len(encabezados) == 2
    for columna in ["cedula", "nombre", "provincia", "total", "posicion"]:
        assert columna in encabezados[0]
    for columna in ["cedula", "nombre", "provincia", "promedio", "posicion"]:
        assert columna in encabezados[1]
    # Datos con tildes y el líder de San José en el ranking.
    assert "San José" in salida
    assert "160202768" in salida
    # show(35) muestra las 29 filas de cada ranking, sin recortar.
    assert "only showing" not in salida

    # Se creó una sola sesión y quedó detenida al final.
    assert len(sesiones) == 1
    assert SparkContext._active_spark_context is None
