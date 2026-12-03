# -*- coding: utf-8 -*-
from __future__ import print_function
import os
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.window import Window
from pyspark.sql.functions import (
    col, from_json, count, sum as spark_sum, when, lit,
    row_number, round as spark_round, coalesce
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, LongType
)

BROKER = os.getenv("KAFKA_BOOTSTRAP_SPARK", "kafka:9092")
TOPICO = os.getenv("KAFKA_TOPIC", "bicing_saturacion_derianmichelhernandez-ship-it")
RUTA_EVENTOS = os.getenv("RUTA_EVENTOS", "/tmp/bicing_eventos_derian")
CHECKPOINT = os.getenv("SPARK_CHECKPOINT", "/tmp/checkpoint_bicing_derian")
RUTA_SALIDA_JSON = os.getenv("RUTA_SALIDA_JSON", "/tmp/bicing_analitica_derian/indicadores_json")
SEGUNDOS_STREAMING = int(os.getenv("SEGUNDOS_STREAMING", "25"))

spark = (SparkSession.builder
         .master("local[1]")
         .appName("Bicing_Saturacion_FormaC_Derian")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

esquema = StructType([
    StructField("station_id", StringType(), True),
    StructField("num_bikes_available", IntegerType(), True),
    StructField("num_docks_available", IntegerType(), True),
    StructField("last_reported", LongType(), True)
])

print("\n=== FASE 1: SPARK STRUCTURED STREAMING (KAFKA -> JSON) ===")
print("Topico:", TOPICO)
print("Checkpoint:", CHECKPOINT)
print("Destino streaming:", RUTA_EVENTOS)

entrada = (spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", BROKER)
    .option("subscribe", TOPICO)
    .option("startingOffsets", "earliest")
    .load())

estaciones_stream = (entrada
    .select(from_json(col("value").cast("string"), esquema).alias("est"))
    .select("est.*")
    .filter(
        col("station_id").isNotNull() &
        col("num_docks_available").isNotNull() &
        col("last_reported").isNotNull()
    ))

consulta = (estaciones_stream.writeStream
    .format("json")
    .outputMode("append")
    .option("path", RUTA_EVENTOS)
    .option("checkpointLocation", CHECKPOINT)
    .start())

consulta.awaitTermination(SEGUNDOS_STREAMING)
progreso = consulta.lastProgress
if progreso:
    print("Ultimo microbatch procesado | batchId:", progreso.get("batchId"),
          "| numInputRows:", progreso.get("numInputRows"),
          "| timestamp:", progreso.get("timestamp"))
consulta.stop()
print("Streaming detenido correctamente.")

print("\n=== FASE 2: CALCULO ANALITICO DE INDICADORES (BATCH) ===")
registros = spark.read.json(RUTA_EVENTOS)
validos = registros.filter(
    col("station_id").isNotNull() &
    col("num_docks_available").isNotNull() &
    (col("num_docks_available") >= 0) &
    col("last_reported").isNotNull()
)

total_registros_capturados = validos.count()

# Conservar exclusivamente la observacion mas reciente por station_id segun last_reported
# En caso de empate en last_reported, se desempata de forma deterministica
ventana = Window.partitionBy("station_id").orderBy(
    col("last_reported").desc(),
    col("num_docks_available").asc(),
    col("num_bikes_available").asc()
)

ultimas_observaciones = (validos
    .withColumn("rn", row_number().over(ventana))
    .filter(col("rn") == 1)
    .drop("rn"))

fecha_calculo = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")

resumen = ultimas_observaciones.agg(
    count("station_id").alias("total_estaciones"),
    coalesce(spark_sum(when(col("num_docks_available") == 0, 1).otherwise(0)), lit(0))
        .alias("estaciones_sin_espacios_libres"),
    coalesce(spark_sum(when(col("num_docks_available") > 0, 1).otherwise(0)), lit(0))
        .alias("estaciones_con_espacios_libres")
)

indicadores = resumen.select(
    lit(fecha_calculo).alias("fecha_calculo"),
    col("total_estaciones"),
    col("estaciones_sin_espacios_libres"),
    col("estaciones_con_espacios_libres"),
    when(
        col("total_estaciones") > 0,
        spark_round((col("estaciones_sin_espacios_libres") * 100.0) / col("total_estaciones"), 2)
    ).otherwise(lit(None).cast("double")).alias("porcentaje_estaciones_sin_espacios_libres")
)

print("Total registros capturados por streaming:", total_registros_capturados)
print("Total estaciones unicas (ultimo last_reported):", ultimas_observaciones.count())
print("=== INDICADORES FORMA C ===")
indicadores.show(truncate=False)

(indicadores.coalesce(1)
    .write.mode("overwrite")
    .json(RUTA_SALIDA_JSON))

print("Archivo JSON generado en:", RUTA_SALIDA_JSON)
spark.stop()
