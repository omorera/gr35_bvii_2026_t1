# Documentación del código

## Introducción

En este documento explicamos cómo organizamos el código de la tarea de ciclistas y las decisiones que tomamos durante su desarrollo. La idea es que sea fácil seguir el proceso, entender para qué sirve cada función y saber dónde hacer cambios si se necesitan.

Buscamos separar la carga de archivos, las validaciones y los cálculos para poder probar cada parte de forma independiente.

## 1. Organización del proyecto

```text
t1/
├── main.py
├── functions/
│   ├── __init__.py
│   └── functions.py
├── util/
│   └── argument_validator.py
├── data/
│   ├── ciclista.csv
│   ├── ruta.csv
│   └── actividad.csv
├── conftest.py
├── pytest.ini
├── tests.py / test_main.py
└── doc/
```

- **`main.py`:** contiene el flujo principal, las uniones, los cálculos y los rankings.
- **`functions/`:** define los esquemas y las funciones para leer los CSV.
- **`util/`:** valida los argumentos recibidos al ejecutar el programa.
- **`data/`:** contiene los tres archivos de entrada, que no tienen encabezados.
- **`conftest.py` y `pytest.ini`:** ayudan a configurar las pruebas.
- **`tests.py` / `test_main.py`:** incluyen las pruebas unitarias.
- **`doc/`:** reúne la documentación adicional.

Preferimos esta organización porque facilita encontrar cada parte del código y probarla sin tener que ejecutar todo el programa.

## 2. ¿Cómo funciona el programa?

El proceso comienza cuando ejecutamos el programa indicando los tres archivos CSV:

```bash
spark-submit main.py ciclista.csv ruta.csv actividad.csv
```

A partir de ahí:

1. Se revisa que los argumentos sean válidos.
2. Se inicia una sesión de Spark.
3. Se cargan los datos de ciclistas, rutas y actividades.
4. Se unen los tres conjuntos de datos.
5. Se calculan los kilómetros por ciclista, provincia y día.
6. Se obtiene el promedio diario de cada ciclista.
7. Se generan los cinco primeros lugares por provincia, tanto por total como por promedio.
8. Finalmente, se cierra la sesión de Spark.

## 3. `functions/functions.py`: esquemas y carga de datos

### Esquemas de los CSV

Definimos un esquema para cada archivo porque los CSV no incluyen encabezados. De esta manera, Spark sabe cómo se llama cada columna y qué tipo de dato debe leer.

| Esquema | Columnas |
|---|---|
| `CICLISTA_SCHEMA` | `cedula` (long), `nombre` (string), `provincia` (string) |
| `RUTA_SCHEMA` | `codigo_ruta` (long), `nombre_ruta` (string), `kilometros` (double) |
| `ACTIVIDAD_SCHEMA` | `codigo_ruta` (long), `cedula` (long), `fecha` (date) |

Usamos `LongType` para las identificaciones, ya que algunas pueden tener muchos dígitos. Los kilómetros se manejan como decimales y las fechas como tipo `date`, para poder hacer sumas y cálculos de días.

Las columnas permiten valores nulos. Esto evita que ciertos datos incorrectos detengan inmediatamente la lectura y nos permite revisar esos casos después.

### `load_csv_data(spark_session, file_path, schema)`

Esta función se encarga de leer un CSV con el esquema que le pasamos y devolver un DataFrame.

La configuramos con:

- `header=False`, porque los archivos no tienen encabezados.
- `dateFormat="yyyy-MM-dd"`, para interpretar las fechas.
- `encoding="UTF-8"`, para leer correctamente tildes y caracteres especiales.

La ventaja de usar una sola función de lectura es que no repetimos el mismo código tres veces. Si necesitamos cambiar alguna opción, basta con hacerlo en un lugar.

Spark utiliza el modo de lectura permisivo por defecto, por lo que algunos valores que no coincidan con el tipo esperado pueden quedar como nulos. Esto debe tenerse presente al revisar la calidad de los datos.

### `load_cyclist_data`, `load_route_data` y `load_activity_data`

Estas funciones llaman a `load_csv_data` con el esquema correspondiente. Las dejamos separadas para que desde el programa principal se entienda claramente qué archivo estamos cargando.

### `functions/__init__.py`

Este archivo permite importar las funciones desde el paquete `functions` sin tener que indicar siempre el archivo interno. Es una forma de simplificar los imports.

## 4. `util/argument_validator.py`: validación de argumentos

### `validate_arguments(args)`

Antes de iniciar Spark, verificamos que el usuario haya indicado exactamente tres archivos, que existan y que tengan extensión `.csv`, sin importar si está escrita en mayúsculas o minúsculas.

Si alguna condición no se cumple, el programa muestra un mensaje y termina con `sys.exit(1)`.

Decidimos validar primero porque es más sencillo corregir un nombre de archivo o una ruta equivocada antes de iniciar Spark y recibir un error más largo.

## 5. `main.py`: manejo de Spark

### `create_spark_session()`

Crea o reutiliza una sesión de Spark con el nombre `Tarea1`. Utilizamos `local[*]` para aprovechar los núcleos disponibles del equipo y configuramos los mensajes en nivel `WARN`, para evitar que la salida se llene de información que no necesitamos revisar constantemente.

El método `getOrCreate()` permite reutilizar una sesión si ya existe.

### `stop_spark_session(spark_session)`

Detiene la sesión cuando termina el procesamiento. También revisa que la sesión no sea `None`, por si ocurrió algún error antes de crearla.

Preferimos pasar la sesión como argumento para no depender de una variable global y poder probar esta función por separado.

## 6. `main.py`: unión de los datos

### `join_data(cyclists_df, routes_df, activities_df)`

Para relacionar la información hacemos dos uniones:

1. Un **inner join** entre actividades y rutas mediante `codigo_ruta`. Así obtenemos los kilómetros asociados a cada actividad. Si una actividad hace referencia a una ruta inexistente, no podemos determinar su distancia y queda fuera de esta unión.
2. Un **left join** desde ciclistas hacia el resultado anterior, utilizando `cedula`. Con esto conservamos a los ciclistas aunque no tengan actividades registradas.

El resultado reúne los campos `cedula`, `nombre`, `provincia`, `codigo_ruta`, `fecha`, `nombre_ruta` y `kilometros`.

Este orden de uniones es importante. Si hiciéramos una unión interna con rutas al final, podríamos perder a los ciclistas sin actividades.

**¿Por qué no quitamos registros repetidos?** Porque un ciclista puede recorrer la misma ruta dos veces en un día. Si elimináramos esas filas solo por coincidir en fecha y ruta, estaríamos dejando kilómetros fuera del cálculo.

Después de la unión, en `init()` se utiliza `fillna(0, "kilometros")` para asignar cero kilómetros a los ciclistas sin actividades. No completamos las fechas faltantes, ya que eso podría alterar el período observado.

## 7. `main.py`: cálculos intermedios

### `calc_total_km_per_cyclist(all_data_join_df)`

Agrupa la información por cédula, nombre y provincia, y suma los kilómetros en una columna llamada `total`.

Este resultado es la base del ranking por kilómetros recorridos. Conservamos el nombre y la provincia para poder identificar a cada persona y clasificarla en el grupo correcto.

### `calc_data_total_days(all_data_join_df)`

Busca la fecha más antigua y la más reciente de las actividades y calcula la diferencia con `datediff`.

Usamos un mismo período para todos los ciclistas, en lugar de contar únicamente los días en que cada uno salió. Así los promedios se calculan bajo una misma referencia.

Según la implementación documentada, si no hay fechas o la diferencia es cero o negativa, la función devuelve un mínimo de un día para evitar dividir entre cero.

**Punto por revisar:** `datediff(fecha_max, fecha_min)` no incluye ambos extremos del intervalo. Si la tarea requiere contar todos los días calendario desde la primera hasta la última fecha, habría que sumar 1 al resultado. Conviene confirmar este criterio con el enunciado y las pruebas antes de modificar el código.

### `calc_avg_km_per_cyclist(total_km_per_cyclist_df, total_days)`

Calcula el promedio diario dividiendo el total de kilómetros de cada ciclista entre la cantidad de días del período:

```text
promedio = total / total_days
```

La función parte del DataFrame que ya contiene los totales, así evitamos repetir el cálculo. Recibe `total_days` como parámetro, lo que también facilita probarla con diferentes períodos.

El resultado conserva `cedula`, `nombre`, `provincia` y `promedio`.

### `calc_total_km_per_province(all_data_join_df)`

Agrupa los registros por provincia y suma los kilómetros de todos sus ciclistas en `total_kilometros`.

Este cálculo sirve para conocer la distancia total registrada en cada provincia. No se utiliza directamente para ordenar a los ciclistas.

### `calc_total_km_per_day(all_data_join_df)`

Agrupa por fecha, cédula y nombre, y suma los kilómetros del día en `total_kilometros`.

Por ejemplo, si una persona hizo dos recorridos en la misma fecha, aquí aparecen sumados en una sola fila. Esto nos permite revisar la actividad diaria y también deja abierta la posibilidad de hacer otros análisis por fecha.

## 8. `main.py`: rankings

### `get_top_from_df(data_frame, group_column, order_column, top_results)`

Esta función genera los primeros lugares de cada grupo. Para hacerlo utiliza una ventana de Spark (`Window`), ordena los resultados de mayor a menor y asigna una posición con `row_number()`.

Después conserva únicamente las filas cuya posición sea menor o igual al número solicitado.

La hicimos genérica para poder utilizarla tanto con el total de kilómetros como con el promedio diario, sin escribir dos funciones casi iguales.

Si una provincia tiene menos de cinco ciclistas, aparecen únicamente los disponibles.

**Punto por revisar:** en la implementación descrita, `row_number()` ordena solo por la métrica. Si dos personas empatan, su orden no queda garantizado. Para que el desempate sea reproducible, recomendamos agregar `cedula` ascendente como segundo criterio de ordenamiento.

## 9. `main.py`: ejecución principal

### `init()`

Esta función coordina todo el proceso. Primero valida los argumentos y luego, dentro de un bloque `try`, crea Spark, carga los archivos, une la información y realiza los cálculos.

Al final muestra dos resultados:

- Top 5 por provincia según kilómetros totales.
- Top 5 por provincia según promedio diario.

Se utiliza `.show(35, ...)` porque, considerando siete provincias y hasta cinco ciclistas por provincia, cada resultado puede tener hasta 35 filas. De esta forma evitamos que Spark muestre solo las primeras 20.

El cierre de Spark está dentro de `finally`, para que se intente liberar la sesión incluso si ocurre un error durante el procesamiento.

### `if __name__ == "__main__": init()`

Este bloque permite ejecutar `init()` cuando corremos `main.py` directamente. Si importamos el archivo desde las pruebas, el programa principal no se inicia automáticamente.

## 10. Configuración de las pruebas

### `conftest.py`

Contiene una *fixture* llamada `spark_session`, que crea una sesión local para las pruebas y la cierra cuando termina el módulo.

Utilizamos `scope="module"` para que las pruebas de un mismo archivo compartan la sesión, en lugar de crear una nueva para cada caso.

### `pytest.ini`

Configura los nombres de archivos que pytest debe reconocer:

```ini
python_files = tests.py test_*.py
```

Esto es útil porque `tests.py` no sigue el patrón habitual `test_*.py` de pytest.

## 11. Consideraciones finales

Con esta estructura intentamos que el código sea fácil de entender y mantener. Cada función tiene una responsabilidad concreta, lo que nos permite revisar errores y hacer pruebas sin depender siempre de la ejecución completa.

Antes de cerrar la entrega, recomendamos verificar dos detalles: cómo se cuentan los días del período de observación y cómo se resuelven los empates en los rankings. Son decisiones pequeñas en el código, pero importantes para que los resultados coincidan con lo solicitado.

**Integrantes:** Oscar Morera y Paula Carreño.
