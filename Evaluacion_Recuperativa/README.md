# Evaluación Recuperativa Big Data 2026 — Caso B (API → HDFS → Spark)

- **Estudiante:** Derian Michel Hernández
- **Usuario GitHub:** `derianmichelhernandez-ship-it`
- **Asignatura:** Big Data — INACAP Sede Renca
- **Caso seleccionado:** Caso B (Recuperación Evaluación 3: API → HDFS → PySpark → Indicadores)
- **Fuente de datos:** `https://api.adsb.lol/v2/point/-33.393/-70.785/1` (tráfico aéreo en proximidades del Aeropuerto Internacional Arturo Merino Benítez - SCL)

## Estructura de la entrega

- `codigo/captura_adsb.py`: Script Python que realiza 30 consultas cada 10 segundos a la API ADS-B, extrae `ac`, incorpora la marca temporal `now` y guarda los registros en formato JSONL.
- `codigo/procesamiento_spark_scl.py`: Programa PySpark que lee directamente desde HDFS (`hdfs://namenode:8020/evaluacion_recuperativa/datos/observaciones_scl.jsonl`), valida esquema y registros, clasifica rangos de altitud y calcula los indicadores I1 e I2.
- `datos/observaciones_scl.jsonl`: Registros capturados desde la API en formato JSON Lines.
- `datos/indicador_i1_altitud.json` y `datos/indicador_i1_altitud.csv`: Resultados del Indicador I1.
- `datos/indicador_i2_velocidad.json` y `datos/indicador_i2_velocidad.csv`: Resultados del Indicador I2.
- `evidencias/`: Capturas de pantalla de la infraestructura operativa, captura de datos, almacenamiento en HDFS y ejecución en Spark.

## Procedimientos ejecutados

1. **Verificación de infraestructura (HDFS y Spark):**
~~~bash
docker compose up -d namenode datanode spark-master
docker ps --format 'table {{.Names}}\t{{.Status}}'
docker exec namenode hdfs dfsadmin -report | head -n 15
~~~

2. **Captura automatizada (30 consultas, intervalo de 10 segundos):**
~~~bash
source ~/venv_bicing/bin/activate
python3 Evaluacion_Recuperativa/codigo/captura_adsb.py
wc -l Evaluacion_Recuperativa/datos/observaciones_scl.jsonl
~~~

3. **Almacenamiento y verificación en HDFS:**
~~~bash
docker cp Evaluacion_Recuperativa/datos/observaciones_scl.jsonl namenode:/tmp/observaciones_scl.jsonl
docker exec namenode bash -c '
hdfs dfs -mkdir -p /evaluacion_recuperativa/datos
hdfs dfs -put -f /tmp/observaciones_scl.jsonl /evaluacion_recuperativa/datos/observaciones_scl.jsonl
hdfs dfs -ls -h /evaluacion_recuperativa/datos/
hdfs dfs -cat /evaluacion_recuperativa/datos/observaciones_scl.jsonl | wc -l
'
~~~

4. **Lectura directa desde HDFS y cálculo de indicadores en PySpark:**
~~~bash
docker cp Evaluacion_Recuperativa/codigo/procesamiento_spark_scl.py spark-master:/tmp/procesamiento_spark_scl.py
docker exec spark-master bash -c '/spark/bin/spark-submit --master "local[1]" /tmp/procesamiento_spark_scl.py'
~~~

## Resultados obtenidos

- **Total de observaciones capturadas (30 consultas):** `2` registros (`hex=e80464`, `flight=LXP252`, marcas temporales `1796942188500` y `1796942198502`).
- **Criterio de cálculo:** Ambos indicadores fueron calculados sobre observaciones acumuladas (sin deduplicación por aeronave), excluyendo altitudes o velocidades inválidas/ausentes y excluyendo observaciones en tierra en I2.

### Indicador I1 — Cantidad de observaciones por rango de altitud

| rango_altitud | cantidad_observaciones |
| :--- | :---: |
| media (10.000 a < 25.000 pies) | 2 |

### Indicador I2 — Velocidad promedio en nudos por rango de altitud

| rango_altitud | observaciones_con_velocidad | velocidad_promedio_nudos |
| :--- | :---: | :---: |
| media (10.000 a < 25.000 pies) | 2 | 241.9 |
