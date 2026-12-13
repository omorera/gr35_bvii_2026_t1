# Documentación del código

Este documento explica, función por función, **qué hace** cada parte del programa y **por qué** está hecha de esa forma.

## Índice

1. [Estructura del proyecto](#1-estructura-del-proyecto)
2. [Flujo general del programa](#2-flujo-general-del-programa)
3. [`functions/functions.py`: esquemas y carga de datos](#3-functionsfunctionspy-esquemas-y-carga-de-datos)
4. [`util/argument_validator.py`: validación de argumentos](#4-utilargument_validatorpy-validación-de-argumentos)
5. [`main.py`: sesión de Spark](#5-mainpy-sesión-de-spark)
6. [`main.py`: unión de los datos](#6-mainpy-unión-de-los-datos)
7. [`main.py`: agregaciones intermedias](#7-mainpy-agregaciones-intermedias)
8. [`main.py`: rankings](#8-mainpy-rankings)
9. [`main.py`: programa principal](#9-mainpy-programa-principal)
10. [Configuración de pruebas](#10-configuración-de-pruebas)

---

## 1. Estructura del proyecto

```
t1/
├── main.py                     # Programa principal: unión, agregaciones, rankings y ejecución
├── functions/
│   ├── __init__.py             # Re-exporta las funciones de functions.py
│   └── functions.py            # Esquemas y funciones de carga de los CSV
├── util/
│   └── argument_validator.py   # Validación de los argumentos de línea de comandos
├── data/                       # ciclista.csv, ruta.csv, actividad.csv (sin encabezado)
├── conftest.py                 # Fixture de pytest con la sesión de Spark
├── pytest.ini                  # Configuración de pytest
├── tests.py / test_main.py     # Pruebas unitarias
└── doc/                        # Documentación
```

**¿Por qué esta organización?** Separa las responsabilidades: la carga de datos, la validación de argumentos y la lógica de cálculo están en lugares distintos. Así cada parte se puede probar de forma aislada, que es lo que pide el enunciado ("el programa principal únicamente invoque funciones reutilizables que puedan ser probadas mediante diferentes pruebas unitarias").

---

## 2. Flujo general del programa

```
spark-submit main.py ciclista.csv ruta.csv actividad.csv
        │
        ▼
validate_arguments ──► create_spark_session
        │
        ▼
load_cyclist_data / load_route_data / load_activity_data
        │
        ▼
join_data  ──►  fillna(0, "kilometros")
        │
        ├──► calc_total_km_per_cyclist ──► get_top_from_df (por total)
        │             │
        │             ▼
        │   calc_avg_km_per_cyclist (con calc_data_total_days) ──► get_top_from_df (por promedio)
        │
        └──► calc_total_km_per_province / calc_total_km_per_day   (agregaciones intermedias)
        │
        ▼
stop_spark_session
```

---

## 3. `functions/functions.py`: esquemas y carga de datos

### Esquemas: `CICLISTA_SCHEMA`, `RUTA_SCHEMA`, `ACTIVIDAD_SCHEMA`

**Qué son:** definen el nombre, el tipo y el orden de las columnas de cada archivo CSV.

| Esquema | Columnas (en orden) |
|---|---|
| `CICLISTA_SCHEMA` | `cedula` (long), `nombre` (string), `provincia` (string) |
| `RUTA_SCHEMA` | `codigo_ruta` (long), `nombre_ruta` (string), `kilometros` (double) |
| `ACTIVIDAD_SCHEMA` | `codigo_ruta` (long), `cedula` (long), `fecha` (date) |

**Por qué:**
- **Los CSV no tienen encabezado.** Sin un esquema, Spark nombraría las columnas `_c0`, `_c1`, `_c2` y las leería todas como texto.
- **Los tipos son explícitos:** `kilometros` como número decimal para poder sumarlo, y `fecha` como fecha real para calcular períodos y agrupar por día.
- **`cedula` es `LongType`** para admitir identificaciones largas, como un DIMEX de 11 o 12 dígitos, sin perder datos.
- **`cedula` y `codigo_ruta` tienen el mismo nombre y tipo** en todos los esquemas donde aparecen, porque son las columnas por las que se hace el join.
- **Todas las columnas aceptan nulos (`True`).** Si una fila viene mal formada, el valor queda en `null` en lugar de detener la carga, y ese caso se puede manejar y probar.

### `load_csv_data(spark_session, file_path, schema)`

**Qué hace:** lee un archivo CSV con Spark aplicando el esquema recibido. Usa `header=False`, `dateFormat="yyyy-MM-dd"` y `encoding="UTF-8"`, y devuelve un DataFrame.

**Por qué:**
- **Es una única función genérica para los tres archivos.** Toda la lógica de lectura está en un solo lugar, y si cambia algo, como el encoding, se cambia una vez.
- **`header=False`:** la primera fila es un dato, no un encabezado, así que no se pierde.
- **`dateFormat="yyyy-MM-dd"`:** convierte el texto de la fecha al tipo `date`, con el formato que indica el enunciado. En los esquemas que no tienen fechas, este parámetro no tiene efecto.
- **`encoding="UTF-8"`:** las tildes y eñes, como en "San José" o "Limón", se leen correctamente.
- **Modo de lectura por defecto (`PERMISSIVE`):** un valor que no se puede convertir al tipo del esquema queda en `null` y no detiene el programa.

### `load_cyclist_data`, `load_route_data`, `load_activity_data`

**Qué hacen:** cada una llama a `load_csv_data` con el esquema que le corresponde.

**Por qué:** le dan un nombre claro a cada carga y evitan que quien las use tenga que conocer los esquemas. Reciben la sesión de Spark y la ruta como parámetros, así que la misma función sirve para el programa principal y para las pruebas.

### `functions/__init__.py`

**Qué hace:** re-exporta todo lo definido en `functions.py` (`from .functions import *`).

**Por qué:** permite importar con `import functions` o `from functions import load_cyclist_data`, aunque el código esté en `functions/functions.py`.

---

## 4. `util/argument_validator.py`: validación de argumentos

### `validate_arguments(args)`

**Qué hace:** recibe la lista de argumentos del programa y verifica que:
1. sean **exactamente 3**,
2. cada uno sea un **archivo que existe**,
3. cada uno tenga **extensión `.csv`** (sin importar mayúsculas o minúsculas).

Si algo falla, muestra un mensaje claro y termina el programa con `sys.exit(1)`.

**Por qué:**
- **Falla rápido y con un mensaje entendible,** en lugar de dejar que Spark se detenga con un error largo y difícil de interpretar.
- **Se ejecuta antes de crear la sesión de Spark,** así que con argumentos incorrectos Spark nunca arranca. Eso ahorra los segundos que toma iniciarlo.
- **El código de salida `1`** indica a la terminal que el programa terminó con error.

---

## 5. `main.py`: sesión de Spark

### `create_spark_session()`

**Qué hace:** crea (o reutiliza) una sesión de Spark llamada "Tarea1", en modo local usando todos los núcleos del procesador (`local[*]`), y reduce los mensajes de log al nivel `WARN`.

**Por qué:**
- **La sesión es el punto de entrada** para leer datos y ejecutar operaciones de Spark.
- **`local[*]`** procesa en paralelo usando todos los núcleos, sin necesidad de un clúster.
- **`getOrCreate()`** evita crear una segunda sesión si ya existe una.
- **`setLogLevel("WARN")`** quita los mensajes informativos de Spark, para que los resultados se lean con claridad.

### `stop_spark_session(spark_session)`

**Qué hace:** detiene la sesión de Spark si existe (es decir, si no es `None`).

**Por qué:**
- **Libera los recursos** que usa Spark al terminar.
- **La revisión de `None`** permite llamarla con seguridad aunque la sesión no se haya llegado a crear, por ejemplo si falló `create_spark_session`.
- **Recibe la sesión como parámetro,** en lugar de usar una variable global, así que se puede probar de forma aislada.

---

## 6. `main.py`: unión de los datos

### `join_data(cyclists_df, routes_df, activities_df)`

**Qué hace:** une los tres DataFrames en dos pasos:
1. **`inner` join de actividades con rutas** por `codigo_ruta`: cada actividad queda emparejada con su ruta y, por lo tanto, con sus kilómetros.
2. **`left` join de ciclistas con el resultado anterior** por `cedula`: se conservan todos los ciclistas.

Resultado: una fila por actividad, más una fila por cada ciclista sin actividades, con las columnas:
```
cedula | nombre | provincia | codigo_ruta | fecha | nombre_ruta | kilometros
```

**Por qué en este orden y con estos tipos de join:**
- **Los kilómetros son una característica de la ruta,** no de la actividad. Cada actividad "vale" lo que mide su ruta, así que primero hay que emparejar cada actividad con su ruta.
- **`inner` con rutas:** una actividad con una ruta que no existe se descarta, porque no se puede saber cuántos kilómetros midió. Las rutas sin actividades tampoco aparecen, porque no aportan kilómetros a ningún ciclista.
- **`left` desde ciclistas:** la tabla de ciclistas es la dominante. Un ciclista sin actividades se conserva, con las columnas de actividad y ruta en `null`, porque debe aparecer en los resultados con 0 km. Una actividad con una cédula que no existe se descarta, porque sin ciclista no hay provincia.
- **El orden importa:** si primero se uniera ciclistas con actividades y después se hiciera un `inner` con rutas, los ciclistas sin actividades (con `codigo_ruta` en `null`) desaparecerían, porque `null` nunca empareja en un join.
- **No se eliminan duplicados:** si un ciclista hace la misma ruta varias veces el mismo día, cada fila es una salida real y sus kilómetros deben sumarse.

**Paso adicional en `init()`: `fillna(0, "kilometros")`**
Después del join, los ciclistas sin actividades tienen `kilometros` en `null`. Se reemplaza por 0 porque recorrieron exactamente 0 km. Así las sumas dan 0 en lugar de `null`. La `fecha` se deja en `null`, porque inventar una fecha alteraría el cálculo del período.

---

## 7. `main.py`: agregaciones intermedias

El enunciado pide dataframes intermedios con el total de kilómetros por persona, por provincia y por día. Cada uno es una función que recibe un DataFrame y devuelve otro, para poder probarlos por separado.

### `calc_total_km_per_cyclist(all_data_join_df)`

**Qué hace:** agrupa por `cedula`, `nombre` y `provincia`, y suma los `kilometros` en la columna `total`. Devuelve una fila por ciclista.

**Por qué:**
- **Es el intermedio "total de kilómetros por persona"** que pide el enunciado, y la base del ranking por total.
- **Agrupa también por `nombre` y `provincia`:** como cada cédula tiene un único nombre y una única provincia, los grupos son los mismos que agrupando solo por cédula. Incluirlos hace que esas columnas se conserven en el resultado: el nombre para mostrar los resultados, y la provincia, que es necesaria para el ranking por provincia.

### `calc_data_total_days(all_data_join_df)`

**Qué hace:** obtiene la fecha más temprana y la más tardía de todas las actividades, y calcula la diferencia en días entre ambas con `datediff`. Si el resultado es `None` (no hay fechas) o menor o igual a 0 (todas las actividades el mismo día), devuelve 1.

**Por qué:**
- **Define el período de evaluación común** para el promedio diario. El detalle de esta decisión está en [`Estrategia_a_seguir_promedio.md`](Estrategia_a_seguir_promedio.md).
- **El período es el mismo para todos los ciclistas,** para que los promedios sean comparables y no tengan sesgo.
- **`min` y `max` ignoran los `null`,** así que las filas de ciclistas sin actividades no afectan el período.
- **El mínimo de 1 día** evita una división entre cero en el promedio, tanto cuando todas las actividades son del mismo día como cuando no hay ninguna fecha.
- **El orden de la condición (`days is None or days <= 0`) importa:** si `days` es `None`, Python ya no evalúa la comparación `None <= 0`, que daría error.

### `calc_avg_km_per_cyclist(total_km_per_cyclist_df, total_days)`

**Qué hace:** a partir del DataFrame de totales por ciclista, calcula `promedio = total / total_days` y devuelve las columnas `cedula`, `nombre`, `provincia` y `promedio`.

**Por qué:**
- **Implementa el promedio diario sobre un período común** (opción A de la estrategia): los días sin actividad cuentan como 0, así que el promedio es el total del ciclista dividido entre los días del período.
- **Parte del intermedio de totales,** no de los datos unidos. Así reutiliza un cálculo ya hecho, y se puede probar a partir de un DataFrame de totales construido a mano, como pide el enunciado.
- **Recibe los días como parámetro,** así que en las pruebas se puede fijar el período sin depender de los datos.
- **El `select` final quita la columna `total`,** para que este DataFrame represente solo el promedio.

### `calc_total_km_per_province(all_data_join_df)`

**Qué hace:** agrupa por `provincia` y suma los `kilometros` en la columna `total_kilometros`. Devuelve una fila por provincia.

**Por qué:** es el intermedio "total de kilómetros por provincia" que pide el enunciado. Responde cuántos kilómetros se recorrieron en cada provincia sumando a todos sus ciclistas. No se usa para el ranking, que ordena ciclistas y no provincias.

### `calc_total_km_per_day(all_data_join_df)`

**Qué hace:** agrupa por `fecha`, `cedula` y `nombre`, y suma los `kilometros` en la columna `total_kilometros`. Devuelve una fila por ciclista y por día.

**Por qué:**
- **Es el intermedio "total de kilómetros por día"** que pide el enunciado.
- **Junta las salidas del mismo día:** si un ciclista salió varias veces el mismo día, sus kilómetros quedan sumados en una sola fila.
- **Es la base para cálculos por día,** como contar los días distintos con actividad de cada ciclista (la opción B de la estrategia).

---

## 8. `main.py`: rankings

### `get_top_from_df(data_frame, group_column, order_column, top_results)`

**Qué hace:**
1. Define una **ventana** (`Window`) que divide las filas por `group_column` y las ordena por `order_column` de mayor a menor.
2. Agrega la columna `posicion` con `row_number()` sobre esa ventana: dentro de cada grupo, numera las filas 1, 2, 3…
3. Filtra las filas con `posicion <= top_results`.

**Por qué:**
- **Spark no tiene una función "top por grupo".** `limit` solo sirve para un top global, y `groupBy` reduce cada grupo a una fila, perdiendo a las personas. Una ventana conserva todas las filas y numera cada una **dentro de su grupo**, que es lo necesario para un top por provincia.
- **Es genérica:** recibe la columna de grupo, la de orden y la cantidad. La misma función sirve para el top por total de kilómetros y para el top por promedio diario, y se prueba una sola vez.
- **`row_number()` asigna posiciones únicas:** cada grupo tiene como máximo `top_results` filas, aunque haya empates. En caso de empate, el orden entre los empatados no está definido.
- **Si un grupo tiene menos filas que `top_results`,** se devuelven todas las que tiene.

---

## 9. `main.py`: programa principal

### `init()`

**Qué hace:**
1. Lee los argumentos y los valida con `validate_arguments`, **antes** de crear Spark.
2. Dentro de un bloque `try`:
   - crea la sesión de Spark,
   - carga los tres CSV,
   - une los datos y reemplaza los kilómetros `null` por 0,
   - calcula el total por ciclista y el promedio diario,
   - muestra el **top 5 por provincia según el total de kilómetros** y el **top 5 por provincia según el promedio diario** (hasta 35 filas cada uno, sin recortar el texto).
3. En el bloque `finally`, detiene la sesión de Spark.

**Por qué:**
- **Validar antes de crear la sesión** evita arrancar Spark cuando los argumentos son incorrectos.
- **El `try/finally` asegura que la sesión siempre se cierre,** aunque ocurra un error a mitad del proceso. La variable `spark_session` se inicia en `None` para que `stop_spark_session` funcione incluso si falla la creación de la sesión.
- **La misma función que crea la sesión es la que la cierra,** así `init()` queda completa por sí misma y se puede probar llamándola directamente.
- **`.show(35, ...)`:** con 7 provincias y hasta 5 ciclistas por provincia, cada ranking puede tener hasta 35 filas. Con el valor por defecto (20 filas) se ocultaría parte del resultado.

### `if __name__ == "__main__": init()`

**Qué hace:** ejecuta `init()` solo cuando el archivo se corre como programa (`spark-submit main.py ...`).

**Por qué:** cuando las pruebas importan `main` para probar sus funciones, este bloque no se ejecuta, así que importar el archivo no inicia el programa.

---

## 10. Configuración de pruebas

### `conftest.py`: fixture `spark_session`

**Qué hace:** crea una sesión de Spark local que las pruebas reciben como parámetro, y la detiene al terminar el módulo de pruebas.

**Por qué:** crear una sesión de Spark toma varios segundos. Con `scope="module"`, todas las pruebas de un archivo comparten la misma sesión en lugar de crear una cada vez.

### `pytest.ini`

**Qué hace:** configura `python_files = tests.py test_*.py`.

**Por qué:** por defecto, pytest solo busca archivos que se llamen `test_*.py` o `*_test.py`. Sin esta configuración, `tests.py` no se ejecutaría. Así basta con correr `pytest` dentro de la carpeta, como pide el enunciado.
