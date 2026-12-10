# -*- coding: utf-8 -*-
from __future__ import print_function
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lower, trim, when, lit, count, avg, round as spark_round
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, LongType
)

RUTA_HDFS = "hdfs://namenode:8020/evaluacion_recuperativa/datos/observaciones_scl.jsonl"
SALIDA_LOCAL = "/tmp/resultados_scl"

spark = (SparkSession.builder
         .master("local[1]")
         .appName("Evaluacion_Recuperativa_CasoB_SCL")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# Esquema explicito (alt_baro como string para soportar tanto "ground" como valores numericos)
esquema = StructType([
    StructField("hex", StringType(), True),
    StructField("flight", StringType(), True),
    StructField("alt_baro", StringType(), True),
    StructField("gs", DoubleType(), True),
    StructField("lat", DoubleType(), True),
    StructField("lon", DoubleType(), True),
    StructField("now", LongType(), True)
])

print("\n=== B2: LECTURA DIRECTA DESDE HDFS ===")
print("Origen HDFS:", RUTA_HDFS)
df = spark.read.schema(esquema).json(RUTA_HDFS)

print("\n=== B3: ESQUEMA, CONTENIDO Y CANTIDAD DE REGISTROS ===")
df.printSchema()
print("Total de registros leidos desde HDFS:", df.count())
df.show(20, truncate=False)

# Transformacion y preparacion de datos
df_prep = (df
    .withColumn("alt_str", lower(trim(col("alt_baro"))))
    .withColumn("alt_num", when(col("alt_str") != "ground", col("alt_str").cast("double")))
    .withColumn(
        "rango_altitud",
        when(col("alt_str") == "ground", lit("en tierra"))
        .when(col("alt_num").isNotNull() & (col("alt_num") < 10000), lit("baja"))
        .when(col("alt_num").isNotNull() & (col("alt_num") >= 10000) & (col("alt_num") < 25000), lit("media"))
        .when(col("alt_num").isNotNull() & (col("alt_num") >= 25000), lit("alta"))
        .otherwise(lit(None).cast("string"))
    ))

# Excluir altitudes invalidas o ausentes
df_alt_valida = df_prep.filter(col("rango_altitud").isNotNull())

print("\n=== DATOS PREPARADOS CON RANGO DE ALTITUD ===")
df_alt_valida.select("hex", "flight", "alt_baro", "alt_num", "rango_altitud", "gs", "now").show(20, truncate=False)

# I1: Cantidad de observaciones acumuladas por rango de altitud
indicador_1 = (df_alt_valida
    .groupBy("rango_altitud")
    .agg(count("*").alias("cantidad_observaciones"))
    .orderBy("rango_altitud"))

# I2: Velocidad promedio en nudos por rango de altitud (excluye en tierra y velocidades invalidas)
df_vel_valida = df_alt_valida.filter(
    (col("rango_altitud") != "en tierra") &
    col("gs").isNotNull() &
    (col("gs") >= 0)
)

indicador_2 = (df_vel_valida
    .groupBy("rango_altitud")
    .agg(
        count("*").alias("observaciones_con_velocidad"),
        spark_round(avg("gs"), 2).alias("velocidad_promedio_nudos")
    )
    .orderBy("rango_altitud"))

print("\n=== B4 - INDICADOR I1: OBSERVACIONES POR RANGO DE ALTITUD ===")
indicador_1.show(truncate=False)

print("\n=== B5 - INDICADOR I2: VELOCIDAD PROMEDIO (NUDOS) POR RANGO DE ALTITUD ===")
indicador_2.show(truncate=False)

# Exportar archivos de resultados (JSON y CSV)
indicador_1.coalesce(1).write.mode("overwrite").json(SALIDA_LOCAL + "/i1_json")
indicador_1.coalesce(1).write.mode("overwrite").option("header", "true").csv(SALIDA_LOCAL + "/i1_csv")
indicador_2.coalesce(1).write.mode("overwrite").json(SALIDA_LOCAL + "/i2_json")
indicador_2.coalesce(1).write.mode("overwrite").option("header", "true").csv(SALIDA_LOCAL + "/i2_csv")

print("Resultados exportados correctamente en:", SALIDA_LOCAL)
spark.stop()
