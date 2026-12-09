import os
import sys
import csv
import math
import time
import argparse

from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BASE = Path(__file__).resolve().parents[1]
HDFS = "hdfs://localhost:9000/smarttaxi"

parser = argparse.ArgumentParser()

parser.add_argument(
    "--conjunto",
    required=True,
    choices=[
        "referencia",
        "entrenamiento",
        "validacion",
        "prueba"
    ]
)

args = parser.parse_args()

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

spark = (
    SparkSession.builder
    .appName("SmartTaxi_Preparacion_" + args.conjunto)
    .master("local[2]")
    .config("spark.driver.memory", "1g")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.files.maxPartitionBytes", "16777216")
    .config("spark.sql.session.timeZone", "America/New_York")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

inicio = time.perf_counter()

carpeta = BASE / "resultados/modelado"
carpeta.mkdir(parents=True, exist_ok=True)

ruta_referencia = f"{HDFS}/analytics/referencia_rutas"
ruta_global = f"{HDFS}/analytics/referencia_global"

print("\nSMARTTAXI BIG DATA")
print("PREPARACION PARA MACHINE LEARNING")
print("Conjunto:", args.conjunto)
print("Spark:", spark.version)
print("Modo:", spark.sparkContext.master)

def guardar_csv(nombre, filas):

    with (carpeta / nombre).open(
        "w", newline="", encoding="utf-8"
    ) as f:

        escritor = csv.DictWriter(
            f,
            fieldnames=list(filas[0].keys())
        )

        escritor.writeheader()
        escritor.writerows(filas)

# Construccion de la referencia historica

if args.conjunto == "referencia":

    enero = spark.read.parquet(
        f"{HDFS}/processed/viajes/mes=2025-01"
    )

    historico = enero.filter(
        (F.col("dia_mes") <= 7)
        &
        (
            F.col("fin_viaje") <
            F.lit("2025-01-08 00:00:00").cast("timestamp_ntz")
        )
    )

    globales = historico.agg(
        F.count("*").alias("viajes"),
        F.avg("duracion_min").alias("duracion_global"),
        F.avg("distancia_km").alias("distancia_global")
    )

    globales.write.mode("overwrite").parquet(ruta_global)

    resumen = spark.read.parquet(ruta_global).first()

    if resumen["viajes"] == 0:
        raise RuntimeError("Referencia historica vacia")

    referencia = historico.groupBy(
        "origen_id",
        "destino_id"
    ).agg(
        F.count("*").alias("ruta_viajes"),
        F.avg("duracion_min").alias("duracion_hist_min"),
        F.avg("distancia_km").alias("distancia_hist_km")
    ).filter(
        F.col("ruta_viajes") >= 20
    )

    referencia.write.mode("overwrite").parquet(
        ruta_referencia
    )

    rutas = spark.read.parquet(ruta_referencia)

    cantidad_rutas = rutas.count()

    print("\nREFERENCIA HISTORICA")
    print("Periodo: 1 al 7 de enero de 2025")
    print("Viajes historicos:", f'{resumen["viajes"]:,}')
    print("Rutas con al menos 20 viajes:", cantidad_rutas)
    print("Duracion global:", round(resumen["duracion_global"], 2))
    print("Distancia global:", round(resumen["distancia_global"], 2))

    print("\nRUTAS HISTORICAS MAS FRECUENTES")

    rutas.orderBy(
        F.desc("ruta_viajes")
    ).show(10)

    guardar_csv(
        "referencia_global.csv",
        [{
            **resumen.asDict(),
            "rutas_disponibles": cantidad_rutas
        }]
    )

# Preparacion de los conjuntos de modelado

else:

    configuraciones = {
        "entrenamiento": ("2025-01", 0.05),
        "validacion": ("2025-02", 0.02),
        "prueba": ("2025-03", 1.0)
    }

    periodo, fraccion = configuraciones[args.conjunto]

    datos = spark.read.parquet(
        f"{HDFS}/processed/viajes/mes={periodo}"
    )

    if args.conjunto == "entrenamiento":
        datos = datos.filter(F.col("dia_mes") >= 8)

    disponibles = datos.count()

    if fraccion < 1:
        datos = datos.sample(
            withReplacement=False,
            fraction=fraccion,
            seed=42
        )

    referencia = spark.read.parquet(ruta_referencia)

    globales = spark.read.parquet(ruta_global).first()

    duracion_global = float(globales["duracion_global"])
    distancia_global = float(globales["distancia_global"])

    datos = datos.join(
        F.broadcast(referencia),
        on=["origen_id", "destino_id"],
        how="left"
    )

    # Tratamiento de rutas sin suficiente historial

    datos = (
        datos.withColumn(
            "ruta_con_historial",
            F.when(F.col("ruta_viajes").isNotNull(), 1)
            .otherwise(0)
        )
        .withColumn(
            "duracion_hist_min",
            F.coalesce(
                F.col("duracion_hist_min"),
                F.lit(duracion_global)
            )
        )
        .withColumn(
            "distancia_hist_km",
            F.coalesce(
                F.col("distancia_hist_km"),
                F.lit(distancia_global)
            )
        )
        .withColumn(
            "log_viajes_hist",
            F.log1p(
                F.coalesce(F.col("ruta_viajes"), F.lit(0))
            )
        )
    )

    # Variables temporales y geograficas

    datos = (
        datos.withColumn(
            "hora_sin",
            F.sin(F.col("hora") * 2 * math.pi / 24)
        )
        .withColumn(
            "hora_cos",
            F.cos(F.col("hora") * 2 * math.pi / 24)
        )
        .withColumn(
            "dia_sin",
            F.sin(
                (F.col("dia_semana") - 1) * 2 * math.pi / 7
            )
        )
        .withColumn(
            "dia_cos",
            F.cos(
                (F.col("dia_semana") - 1) * 2 * math.pi / 7
            )
        )
        .withColumn(
            "misma_zona",
            (F.col("origen_id") == F.col("destino_id"))
            .cast("int")
        )
        .withColumn(
            "mismo_distrito",
            F.coalesce(
                (
                    F.col("borough_origen") ==
                    F.col("borough_destino")
                ).cast("int"),
                F.lit(0)
            )
        )
    )

    # Seleccion de variables predictivas

    final = datos.select(
        "origen_id",
        "destino_id",
        "inicio_viaje",
        "hora_sin",
        "hora_cos",
        "dia_sin",
        "dia_cos",
        "fin_semana",
        "misma_zona",
        "mismo_distrito",
        "duracion_hist_min",
        "distancia_hist_km",
        "log_viajes_hist",
        "ruta_con_historial",
        F.col("duracion_min").cast("double").alias("label")
    )

    ruta_salida = (
        f"{HDFS}/processed/modelado/{args.conjunto}"
    )

    final.write.mode("overwrite").option(
        "maxRecordsPerFile", 500000
    ).parquet(ruta_salida)

    guardados = spark.read.parquet(ruta_salida)

    resumen = guardados.agg(
        F.count("*").alias("registros"),
        F.sum("ruta_con_historial").alias("con_historial"),
        F.avg("label").alias("duracion_promedio")
    ).first()

    n = resumen["registros"]

    if n == 0:
        raise RuntimeError("Conjunto de modelado vacio")

    cobertura = resumen["con_historial"] / n * 100

    print("\nRESUMEN DEL CONJUNTO")
    print("Periodo:", periodo)
    print("Registros disponibles:", f"{disponibles:,}")
    print("Fraccion seleccionada:", fraccion)
    print("Registros preparados:", f"{n:,}")
    print("Variables predictivas:", 11)
    print("Cobertura historica:", round(cobertura, 2), "%")
    print("Duracion promedio:", round(resumen["duracion_promedio"], 2))

    print("\nMUESTRA DE DATOS")

    guardados.select(
        "origen_id",
        "destino_id",
        "duracion_hist_min",
        "distancia_hist_km",
        "ruta_con_historial",
        "label"
    ).show(10)

    guardar_csv(
        f"{args.conjunto}.csv",
        [{
            "conjunto": args.conjunto,
            "periodo": periodo,
            "disponibles": disponibles,
            "fraccion": fraccion,
            "registros": n,
            "cobertura_historica": round(cobertura, 2)
        }]
    )

    print("Destino:", ruta_salida)

print("\nRESULTADO FINAL")
print("Tiempo:", round(time.perf_counter() - inicio, 2), "segundos")
print("Estado: Preparacion finalizada correctamente")

spark.stop()
