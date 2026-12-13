# Estrategia para el cálculo del promedio diario de kilómetros

## 1. Contexto

El enunciado de la Tarea #1 pide, para cada provincia, el **top 5 de ciclistas** según dos criterios:

1. El **total de kilómetros recorridos**.
2. El **promedio diario de kilómetros recorridos**.

El enunciado no dice cómo calcular el "promedio diario". En particular, no dice **entre cuántos días** se divide el total de kilómetros de cada ciclista. Según cómo se defina ese divisor, el resultado y el ranking cambian.

Este documento explica la estrategia elegida, por qué se eligió y qué consecuencias tiene.

---

## 2. Conceptos previos

- **Los kilómetros pertenecen a la ruta, no a la actividad.** Cada ruta tiene una longitud fija (`kilometros`). Cada vez que un ciclista hace una actividad en una ruta, recorre la longitud de esa ruta.
- **Una actividad es una salida real.** Si un ciclista hace la misma ruta varias veces el mismo día, cada salida cuenta. Por ejemplo, tres vueltas a una ruta de 5.20 km suman 15.60 km ese día. Por eso **no se eliminan registros repetidos**.
- **Un ciclista sin actividades** sigue existiendo en los datos y debe aparecer en los resultados con 0 km.

---

## 3. Alternativas consideradas

Ejemplo, con un período de 30 días:

| Ciclista | Días que salió | Total km |
|---|---|---|
| Ana | 1 (una sola salida) | 100 |
| Luis | 10 | 150 |

| Opción | Divisor | Promedio de Ana | Promedio de Luis |
|---|---|---|---|
| **A. Período común** | Días del período (30), igual para todos | 100 ÷ 30 = **3.33** | 150 ÷ 30 = **5.00** |
| **B. Días con actividad** | Días distintos en que salió cada ciclista | 100 ÷ 1 = **100.00** | 150 ÷ 10 = **15.00** |

- **Opción A:** mide la producción de cada ciclista **durante el mismo período de observación**.
- **Opción B:** mide la intensidad **solo en los días en que el ciclista salió**.

---

## 4. Estrategia elegida: opción A (período común)

### 4.1 Definición

1. **Período de evaluación:** se toman la **fecha más temprana** y la **fecha más tardía** de todas las actividades registradas. La cantidad de días del período es la **diferencia entre ambas fechas**, calculada con `datediff`. Por ejemplo, del 1 al 30 de noviembre la diferencia es de 29 días. El período es **el mismo para todos los ciclistas**.
   - Si todas las actividades son del mismo día, la diferencia es 0. En ese caso el período se toma como **1 día**, para evitar una división entre cero.
2. **Kilómetros por ciclista y por día:** se suman los kilómetros de todas las salidas de cada ciclista en cada día.
3. **Días sin actividad:** cuentan como **0 km**. Un ciclista sin ninguna actividad tiene 0 km en todos los días del período.
4. **Promedio diario por ciclista:**

```
promedio_diario = (suma de los km diarios del ciclista en el período) / (días del período)
```

Como los días sin actividad aportan 0, la suma de los km diarios es igual al **total de km del ciclista**. Entonces la fórmula equivale a:

```
promedio_diario = total_km_del_ciclista / días_del_período
```

### 4.2 Justificación

El problema se plantea como un **estudio de observación**: se observan N ciclistas durante un período de M días y se registra cuántos kilómetros recorre cada uno. En un estudio así, la práctica estadística correcta es:

- **Evaluar a todos sobre la misma ventana de observación.** Así los resultados son comparables entre sí.
- **Tratar un día sin actividad como una observación con valor 0**, no como un dato faltante. Que el ciclista no haya salido es información real.

### 4.3 Por qué no la opción B

La opción B tiene un **sesgo**: favorece a quien sale pocas veces con muchos kilómetros. En el ejemplo, Ana hizo una sola salida de 100 km y obtiene un promedio de 100 km/día, muy por encima de Luis, que salió 10 veces y recorrió más kilómetros en total. El promedio de B no representa la actividad real de Ana durante el período, sino solo la de su único día.

Con la opción A, Ana queda en 3.33 km/día y Luis en 5.00 km/día, lo que refleja mejor la actividad de cada uno durante todo el período.

---

## 5. Consecuencia: los dos rankings coinciden

Con la opción A, el divisor (días del período) es **el mismo para todos los ciclistas**. Dividir todos los totales entre el mismo número **no cambia el orden** entre ellos:

| Ciclista | Total km | Promedio diario (÷ 30) | Posición en ambos rankings |
|---|---|---|---|
| Luis | 150 | 5.00 | 1 |
| Ana | 90 | 3.00 | 2 |
| María | 60 | 2.00 | 3 |

Por eso, **el ranking por promedio diario tiene el mismo orden que el ranking por total de kilómetros**. Solo cambia el valor que se muestra: km totales en uno y km por día en el otro.

**No es un error de implementación.** Es la consecuencia matemática de evaluar a todos sobre el mismo período. Si el problema se analiza como un estudio estadístico bien diseñado, el segundo ranking no aporta información adicional. Esto sugiere que el enunciado busca practicar **dos tipos de agregación en Spark** (una suma y un promedio sobre un intermedio diario), más que medir el rendimiento de forma rigurosa.

---

## 6. Trabajo adicional: opción B como demostración

Para mostrar que la agregación alternativa también se puede hacer en Spark, se implementa además la **opción B**:

```
promedio_dias_activos = total_km_del_ciclista / cantidad de días distintos con actividad
```

- Usa el intermedio de **kilómetros por ciclista y por día**. Ahí, varias salidas del mismo día se agrupan en un solo día, para no contar ese día más de una vez.
- Se implementa y se prueba con pruebas unitarias.
- **No se usa en el ranking oficial.** Su objetivo es solo demostrar la técnica y permitir comparar ambos enfoques.

---

## 7. Casos especiales

| Caso | Tratamiento |
|---|---|
| Ciclista sin actividades | Se conserva en los resultados con total 0 y promedio 0 |
| Misma ruta varias veces el mismo día | Todas las salidas suman kilómetros |
| Actividad con una ruta inexistente | Se descarta, porque sin ruta no se conocen los kilómetros |
| Actividad con una cédula inexistente | Se descarta, porque sin ciclista no hay provincia |
| Fechas nulas (ciclistas sin actividades) | No se usan para calcular el período (fecha mínima y máxima) |

---

## 8. Relación con las agregaciones intermedias del enunciado

El enunciado pide dataframes intermedios con:

| Intermedio | Agrupado por | Uso |
|---|---|---|
| Total de km por persona | ciclista | Ranking por total de km y base del promedio A |
| Total de km por provincia | provincia | Agregación solicitada por el enunciado |
| Total de km por día | ciclista y fecha | Base de la opción B y agregación solicitada por el enunciado |

---

## 9. Resumen

- **Métrica oficial:** promedio diario sobre un **período común** (diferencia en días entre la fecha mínima y la máxima, con un mínimo de 1 día; días sin actividad = 0).
- **Razón:** es el enfoque estadísticamente correcto y no tiene el sesgo hacia quien sale poco con muchos kilómetros.
- **Consecuencia aceptada:** el ranking por promedio diario coincide en orden con el ranking por total de kilómetros.
- **Trabajo adicional:** el promedio sobre días con actividad (opción B) se implementa solo como demostración.
