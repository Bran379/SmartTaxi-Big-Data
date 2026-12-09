import os
import sys
import csv
import math
import time
import argparse

from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import (
    LinearRegression,
    RandomForestRegressor,
    GBTRegressor
)

BASE = Path(__file__).resolve().parents[1]
HDFS = "hdfs://localhost:9000/smarttaxi"

parser = argparse.ArgumentParser()

parser.add_argument(
    "--modelo",
    required=True,
    choices=[
        "baseline",
        "lineal",
        "random_forest",
        "gbt"
    ]
)

args = parser.parse_args()

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

spark = (
    SparkSession.builder
    .appName("SmartTaxi_Modelo_" + args.modelo)
    .master("local[2]")
    .config("spark.driver.memory", "1g")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.session.timeZone", "America/New_York")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("\nSMARTTAXI BIG DATA")
print("ENTRENAMIENTO Y VALIDACION")
print("Modelo:", args.modelo)
print("Spark:", spark.version)
print("Modo:", spark.sparkContext.master)

validacion = spark.read.parquet(
    f"{HDFS}/processed/modelado/validacion"
)

variables = [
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
    "ruta_con_historial"
]

resultados = []

# Calculo de metricas

def evaluar(nombre, predicciones, entrenamiento, tiempo):

    inicio = time.perf_counter()

    error = F.col("prediction") - F.col("label")

    estadisticas = predicciones.agg(
        F.count("*").alias("n"),
        F.avg(F.abs(error)).alias("mae"),
        F.avg(error * error).alias("mse"),
        F.var_pop("label").alias("varianza")
    ).first()

    mae = float(estadisticas["mae"])
    mse = float(estadisticas["mse"])

    rmse = math.sqrt(mse)
    r2 = 1 - mse / estadisticas["varianza"]

    fila = {
        "modelo": nombre,
        "registros_entrenamiento": entrenamiento,
        "registros_validacion": estadisticas["n"],
        "mae": round(mae, 4),
        "rmse": round(rmse, 4),
        "r2": round(r2, 4),
        "tiempo_entrenamiento_s": round(tiempo, 2),
        "tiempo_validacion_s": round(
            time.perf_counter() - inicio, 2
        )
    }

    resultados.append(fila)

    print("\nRESULTADOS DEL MODELO")
    print("Modelo:", nombre)
    print("Registros de entrenamiento:", entrenamiento)
    print("Registros de validacion:", estadisticas["n"])
    print("MAE:", fila["mae"], "minutos")
    print("RMSE:", fila["rmse"], "minutos")
    print("R2:", fila["r2"])
    print("Tiempo de entrenamiento:", fila["tiempo_entrenamiento_s"])

# Modelos de referencia

if args.modelo == "baseline":

    globales = spark.read.parquet(
        f"{HDFS}/analytics/referencia_global"
    ).first()

    evaluar(
        "Promedio_global",
        validacion.withColumn(
            "prediction",
            F.lit(float(globales["duracion_global"]))
        ),
        globales["viajes"],
        0
    )

    evaluar(
        "Promedio_por_ruta",
        validacion.withColumn(
            "prediction",
            F.col("duracion_hist_min")
        ),
        globales["viajes"],
        0
    )

# Modelos de SparkML

else:

    entrenamiento = spark.read.parquet(
        f"{HDFS}/processed/modelado/entrenamiento"
    )

    cantidad = entrenamiento.count()

    ensamblador = VectorAssembler(
        inputCols=variables,
        outputCol="features"
    )

    if args.modelo == "lineal":

        algoritmo = LinearRegression(
            featuresCol="features",
            labelCol="label",
            maxIter=50,
            regParam=0.01
        )

    elif args.modelo == "random_forest":

        algoritmo = RandomForestRegressor(
            featuresCol="features",
            labelCol="label",
            numTrees=20,
            maxDepth=6,
            maxBins=32,
            maxMemoryInMB=64,
            seed=42
        )

    else:

        algoritmo = GBTRegressor(
            featuresCol="features",
            labelCol="label",
            maxIter=20,
            maxDepth=5,
            maxBins=32,
            maxMemoryInMB=64,
            seed=42
        )

    pipeline = Pipeline(
        stages=[ensamblador, algoritmo]
    )

    print("\nEntrenando modelo...")
    print("Registros:", f"{cantidad:,}")

    inicio = time.perf_counter()

    modelo = pipeline.fit(entrenamiento)

    tiempo = time.perf_counter() - inicio

    predicciones = modelo.transform(validacion)

    evaluar(
        args.modelo,
        predicciones,
        cantidad,
        tiempo
    )

    ruta_modelo = f"{HDFS}/models/{args.modelo}"

    modelo.write().overwrite().save(ruta_modelo)

    print("\nMUESTRA DE PREDICCIONES")

    predicciones.select(
        "origen_id",
        "destino_id",
        F.round("label", 2).alias("real_min"),
        F.round("prediction", 2).alias("predicho_min")
    ).show(10)

    print("Modelo almacenado:", ruta_modelo)

# Guardado de metricas

carpeta = BASE / "resultados/metrics"

carpeta.mkdir(parents=True, exist_ok=True)

archivo = carpeta / f"metricas_{args.modelo}.csv"

with archivo.open(
    "w", newline="", encoding="utf-8"
) as f:

    escritor = csv.DictWriter(
        f,
        fieldnames=list(resultados[0].keys())
    )

    escritor.writeheader()
    escritor.writerows(resultados)

print("\nArchivo generado:", archivo.name)
print("Estado: Evaluacion finalizada correctamente")

spark.stop()
