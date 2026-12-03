# Evaluación Final Práctica — Apache Kafka y Spark Structured Streaming (Forma C)

- **Estudiante:** Derian Michel Hernández
- **Usuario GitHub:** `derianmichelhernandez-ship-it`
- **Asignatura:** Big Data — INACAP
- **Fuente de datos:** API pública Citybikes — Bicing Barcelona (`https://api.citybik.es/gbfs/2/bicing/station_status.json`)
- **Tópico Kafka:** `bicing_saturacion_derianmichelhernandez-ship-it` (3 particiones, factor de replicación 1)

## Dashboard Público (Google Looker Studio)

- **URL pública:** https://datastudio.google.com/reporting/d62d2bad-20ff-4418-b2fc-897b4351a27f

## Resumen del corte analítico publicado

- **Fecha de cálculo:** `2026-12-03T21:59:31Z`
- **Total de estaciones analizadas (únicas por último `last_reported`):** `547`
- **Estaciones sin espacios libres (`num_docks_available = 0`):** `20`
- **Estaciones con espacios libres (`num_docks_available > 0`):** `527`
- **Porcentaje de estaciones sin espacios libres:** `3.66%`

## Instrucciones de ejecución

1. **Levantar infraestructura (Docker):**
~~~bash
docker compose start zookeeper kafka spark-master
~~~

2. **Crear el tópico en Kafka (3 particiones, replicación 1):**
~~~bash
docker exec kafka bash -lc 'kafka-topics --bootstrap-server 172.27.1.16:9092 --create --if-not-exists --topic bicing_saturacion_derianmichelhernandez-ship-it --partitions 3 --replication-factor 1'
~~~

3. **Ejecutar el productor Python (en entorno virtual fuera del repositorio):**
~~~bash
source ~/venv_bicing/bin/activate
python3 Evaluacion_Kafka_C/productor_citybikes.py
~~~

4. **Ejecutar el procesamiento Spark (Structured Streaming + cálculo analítico y JSON):**
~~~bash
docker cp Evaluacion_Kafka_C/procesamiento_spark.py spark-master:/tmp/procesamiento_spark.py
docker exec spark-master bash -lc '/spark/bin/spark-submit --master "local[1]" --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 /tmp/procesamiento_spark.py'
~~~

5. **Recuperar el archivo JSON generado por Spark:**
~~~bash
ARCHIVO_JSON=$(docker exec spark-master bash -lc 'ls /tmp/bicing_analitica_derian/indicadores_json/part-*.json | head -n 1')
docker cp "spark-master:${ARCHIVO_JSON}" Evaluacion_Kafka_C/resultados/indicadores.json
~~~
