Tarea No. 1: Análisis de ciclistas
Integrantes: Oscar Morera y Paula Carreño
Descripción
Este proyecto utiliza Apache Spark (PySpark) para integrar tres archivos CSV (`ciclistas`, `rutas` y `actividades`) e identificar los cinco ciclistas con mayor distancia recorrida por provincia.
Se calculan dos métricas:
Kilómetros totales: suma de las distancias de todas las actividades válidas del ciclista.
Promedio diario de kilómetros: kilómetros totales divididos entre la duración completa del período de observación, incluyendo días sin actividad.
El objetivo es comparar a todos los participantes sobre una misma ventana temporal.
Estructura del repositorio
```text
T1/
├── main.py          # Integración, agregaciones, rankings y ejecución
├── Functions/       # Esquemas y funciones de carga de archivos
├── Util/            # Funciones de validación
├── Tests/           # Pruebas unitarias
├── conftest.py      # Configuración de la sesión Spark para pytest
├── Data/            # Archivos CSV de entrada
└── Doc/             # Documentación complementaria
```
> La estructura representa la organización descrita para el proyecto. Ajustar los nombres si difieren de los del repositorio real.
Flujo de procesamiento
Cargar los archivos CSV con los esquemas correspondientes.
Validar los campos necesarios para el análisis.
Unir los datos de ciclistas, actividades y rutas mediante joins.
Conservar las actividades válidas, incluso cuando coincidan la fecha y la ruta.
Agregar los kilómetros recorridos por ciclista y provincia.
Determinar el período común de observación.
Calcular el promedio diario y generar el top 5 por provincia.
Reglas de calidad de datos
Actividades repetidas: no se eliminan automáticamente los registros con la misma ruta o fecha, ya que un ciclista puede completar la misma ruta varias veces en un día.
Distancia no disponible: se excluyen del cálculo los registros sin información suficiente para determinar los kilómetros recorridos.
Provincia no disponible: se excluyen del ranking los ciclistas sin provincia asignada.
Integridad de las uniones: se debe comprobar que los joins no multipliquen actividades debido a claves duplicadas en las tablas de referencia.
Estas reglas buscan conservar la actividad legítima y evitar distorsiones en los resultados.
Metodología de cálculo
1. Kilómetros totales
Para cada ciclista se suman las distancias de sus actividades válidas:
```text
km_totales = SUM(km_actividad)
```
2. Período de observación
Se propone utilizar un período común definido por la primera y la última fecha de actividad del conjunto de datos:
```python
dias_observacion = datediff(fecha_maxima, fecha_minima) + 1
```
El `+ 1` permite incluir ambos extremos del intervalo. Por ejemplo, del 1 al 30 de noviembre hay 30 días calendario.
Importante: la descripción inicial también menciona un período fijo de 30 días. Antes de entregar el proyecto, se debe confirmar cuál regla exige el enunciado y asegurar que el código implemente exactamente esa regla. Si el período es fijo, el denominador debe ser 30; si es dinámico, debe calcularse con las fechas globales de las actividades.
3. Promedio diario
```text
promedio_diario_km = km_totales / dias_observacion
```
Se usa el mismo denominador para todos los ciclistas, no únicamente sus días activos.
Ejemplo: un ciclista recorre 15 km y 10 km el día 1, 20 km el día 5 y 15 km el día 12. En un período de 30 días:
Total: 60 km.
Promedio diario: 60 / 30 = 2 km/día.
Este enfoque permite comparar a los participantes sobre la misma duración del estudio.
Rankings por provincia
Se identifican los cinco primeros ciclistas de cada provincia según:
Kilómetros totales, en orden descendente.
Promedio diario de kilómetros, en orden descendente.
Desempate: cuando dos ciclistas tienen el mismo valor, se ordenan por número de cédula ascendente, para obtener un resultado reproducible.
> **Nota:** si todos los ciclistas comparten el mismo número de días de observación, ambos rankings tendrán exactamente el mismo orden, porque el promedio diario es proporcional al total de kilómetros.
Ejecución
Ejecutar los comandos desde la carpeta principal `T1`.
Requisitos generales: Python, PySpark y pytest, en versiones compatibles con el entorno del proyecto.
Ejemplo de ejecución, si `main.py` es el punto de entrada ejecutable:
```bash
spark-submit main.py
```
Para ejecutar las pruebas unitarias, si pytest está configurado en el entorno:
```bash
python -m pytest Tests/
```
> Estos comandos son orientativos y deben verificarse contra el código y la configuración real del repositorio. También se recomienda documentar cómo instalar las dependencias y dónde se guarda el resultado.
Pruebas unitarias
El proyecto contempla 80 pruebas unitarias con pytest, apoyadas por una sesión Spark configurada en `conftest.py`.
Las pruebas individuales permiten comprobar el comportamiento de las funciones y facilitar el mantenimiento. Entre los casos importantes para validar se encuentran:
Carga de archivos y verificación de esquemas.
Actividades legítimas con fecha y ruta repetidas.
Registros sin kilómetros o provincia.
Cálculo del período, incluidos los días inicial y final.
Totales y promedios diarios.
Ordenamiento, empates y límite de cinco ciclistas por provincia.
> La lista anterior describe escenarios recomendados; debe verificarse cuáles están cubiertos por las pruebas implementadas. La cantidad de pruebas no implica por sí sola que todas hayan pasado.
Documentación
Las funciones del código se documentan indicando su propósito, parámetros, transformaciones y resultados esperados. La carpeta `Doc/` contiene la documentación complementaria necesaria.
Uso de inteligencia artificial
Se utilizó Microsoft Copilot como apoyo para mejorar el formato, la estructura y la redacción de la documentación.
Autores
Oscar Morera
Paula Carreño
