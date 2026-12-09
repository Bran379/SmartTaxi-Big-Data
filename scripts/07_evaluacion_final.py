import os
import sys
import csv
import json
import math
import time
import socket

from pathlib import Path
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import PipelineModel

# Configuracion del proyecto

BASE = Path(__file__).resolve().parents[1]
HDFS = "hdfs://localhost:9000/smarttaxi"

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

spark = (
    SparkSession.builder
    .appName("SmartTaxi_Evaluacion_Final")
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

METRICAS = BASE / "resultados/metrics"
PREDICCIONES = BASE / "resultados/predictions"

METRICAS.mkdir(parents=True, exist_ok=True)
PREDICCIONES.mkdir(parents=True, exist_ok=True)

print("\nSMARTTAXI BIG DATA")
print("EVALUACION FINAL DEL MODELO")
print("Equipo:", socket.gethostname())
print("Fecha:", datetime.now())
print("Spark:", spark.version)
print("Modo:", spark.sparkContext.master)

# Recuperacion del modelo seleccionado

with (METRICAS / "modelo_seleccionado.json").open() as f:
    seleccion = json.load(f)

nombre = seleccion["modelo"]

ruta_modelo = f"{HDFS}/models/{nombre}"

modelo = PipelineModel.load(ruta_modelo)

print("\nMODELO SELECCIONADO")
print("Modelo:", nombre)
print("MAE de validacion:", seleccion["mae_validacion"])
print("Ruta:", ruta_modelo)

# Lectura del conjunto independiente

prueba = spark.read.parquet(
    f"{HDFS}/processed/modelado/prueba"
)

globales = spark.read.parquet(
    f"{HDFS}/analytics/referencia_global"
).first()

duracion_global = float(globales["duracion_global"])

print("\nCONJUNTO DE PRUEBA")
print("Periodo: Marzo de 2025")
print("Registros esperados: 4,052,066")
print("Evaluando sin reentrenamiento")

# Generacion de predicciones

comienzo = time.perf_counter()

predicciones = modelo.transform(prueba).select(
    "origen_id",
    "destino_id",
    "inicio_viaje",
    "ruta_con_historial",
    F.col("label").alias("real_min"),
    F.col("prediction").alias("predicho_min"),
    F.col("duracion_hist_min").alias("baseline_ruta"),
    F.lit(duracion_global).alias("baseline_global")
)

predicciones = predicciones.withColumn(
    "error_absoluto",
    F.abs(F.col("real_min") - F.col("predicho_min"))
)

ruta_salida = f"{HDFS}/predictions/marzo_2025"

predicciones.write.mode("overwrite").option(
    "compression", "snappy"
).option(
    "maxRecordsPerFile", 500000
).parquet(ruta_salida)

tiempo_prediccion = time.perf_counter() - comienzo

print("\nPREDICCIONES ALMACENADAS")
print("Destino:", ruta_salida)
print(
    "Tiempo de prediccion y escritura:",
    round(tiempo_prediccion, 2),
    "segundos"
)

# Lectura de predicciones almacenadas

datos = spark.read.parquet(ruta_salida)

# Modelos que se compararan

modelos = {
    nombre: "predicho_min",
    "Promedio_por_ruta": "baseline_ruta",
    "Promedio_global": "baseline_global"
}

# Calculo conjunto de estadisticas

expresiones = [
    F.count("*").alias("registros"),
    F.var_pop("real_min").alias("varianza")
]

invalido = F.col("ruta_con_historial").isNull() | (
    ~F.col("ruta_con_historial").isin(0, 1)
)

for columna in ["real_min", *modelos.values()]:

    c = F.col(columna)

    invalido = (
        invalido
        | c.isNull()
        | F.isnan(c)
        | (F.abs(c) == float("inf"))
    )

expresiones.append(
    F.sum(
        F.when(invalido, 1).otherwise(0)
    ).alias("invalidos")
)

for clave, columna in modelos.items():

    error = F.col(columna) - F.col("real_min")

    expresiones.extend([
        F.avg(F.abs(error)).alias(f"{clave}_mae"),

        F.avg(error * error).alias(f"{clave}_mse"),

        F.avg(error).alias(f"{clave}_sesgo"),

        F.avg(
            F.when(F.abs(error) <= 5, 1.0)
            .otherwise(0.0)
        ).alias(f"{clave}_error5")
    ])

estadisticas = datos.rollup(
    "ruta_con_historial"
).agg(*expresiones).collect()

general = next(
    f for f in estadisticas
    if f["ruta_con_historial"] is None
)

if general["registros"] != 4052066:
    raise RuntimeError("El total evaluado no coincide")

if general["invalidos"] != 0:
    raise RuntimeError("Se detectaron valores invalidos")

# Construccion del resumen de metricas

resultados = []

for fila in estadisticas:

    segmento = fila["ruta_con_historial"]

    if segmento is None:
        grupo = "Todos"
    elif segmento == 1:
        grupo = "Con_historial"
    else:
        grupo = "Sin_historial"

    for clave in modelos:

        mae = float(fila[f"{clave}_mae"])
        mse = float(fila[f"{clave}_mse"])

        varianza = fila["varianza"]

        r2 = (
            round(1 - mse / varianza, 4)
            if varianza and varianza > 0
            else None
        )

        resultados.append({
            "modelo": clave,
            "periodo": "2025-03",
            "segmento": grupo,
            "registros": fila["registros"],
            "mae": round(mae, 4),
            "rmse": round(math.sqrt(mse), 4),
            "r2": r2,
            "sesgo_min": round(
                fila[f"{clave}_sesgo"], 4
            ),
            "error_hasta_5_min_pct": round(
                fila[f"{clave}_error5"] * 100, 2
            )
        })

# Resultados generales

print("\nRESULTADOS GENERALES DE MARZO")

for fila in resultados:

    if fila["segmento"] != "Todos":
        continue

    print("\nModelo:", fila["modelo"])
    print("Registros:", f'{fila["registros"]:,}')
    print("MAE:", fila["mae"], "minutos")
    print("RMSE:", fila["rmse"], "minutos")
    print("R2:", fila["r2"])
    print(
        "Error de hasta 5 minutos:",
        fila["error_hasta_5_min_pct"], "%"
    )

# Comparacion por cobertura historica

print("\nRENDIMIENTO POR COBERTURA HISTORICA")

for fila in resultados:

    if fila["modelo"] != nombre:
        continue

    if fila["segmento"] == "Todos":
        continue

    print("\nSegmento:", fila["segmento"])
    print("Registros:", f'{fila["registros"]:,}')
    print("MAE:", fila["mae"])
    print("RMSE:", fila["rmse"])
    print("R2:", fila["r2"])

# Guardado de metricas finales

archivo = METRICAS / "evaluacion_final.csv"

with archivo.open(
    "w", newline="", encoding="utf-8"
) as f:

    escritor = csv.DictWriter(
        f,
        fieldnames=list(resultados[0].keys())
    )

    escritor.writeheader()
    escritor.writerows(resultados)

# Muestra de predicciones

print("\nMUESTRA DE PREDICCIONES REALES")

datos.select(
    "origen_id",
    "destino_id",
    F.round("real_min", 2).alias("real"),
    F.round("predicho_min", 2).alias("predicho"),
    F.round("error_absoluto", 2).alias("error")
).show(10)

# Exportacion de una muestra para visualizacion

muestra = datos.sample(
    withReplacement=False,
    fraction=0.001,
    seed=42
).limit(10000)

filas = muestra.collect()

with (PREDICCIONES / "muestra_marzo.csv").open(
    "w", newline="", encoding="utf-8"
) as f:

    escritor = csv.writer(f)
    escritor.writerow(muestra.columns)

    for fila in filas:
        escritor.writerow(list(fila))

# Comparacion entre validacion y prueba

mejor = next(
    f for f in resultados
    if f["modelo"] == nombre
    and f["segmento"] == "Todos"
)

referencia = next(
    f for f in resultados
    if f["modelo"] == "Promedio_por_ruta"
    and f["segmento"] == "Todos"
)

print("\nCOMPARACION VALIDACION Y PRUEBA")
print("MAE validacion:", seleccion["mae_validacion"])
print("MAE prueba:", mejor["mae"])

print(
    "Mejora frente al promedio por ruta:",
    round(
        (referencia["mae"] - mejor["mae"])
        / referencia["mae"] * 100,
        2
    ),
    "%"
)

print("\nRESULTADO FINAL")
print("Modelo:", nombre)
print("Registros evaluados:", f'{general["registros"]:,}')
print("Registros invalidos:", general["invalidos"])
print("Predicciones exportadas al CSV:", len(filas))
print("Archivo generado:", archivo.name)
print(
    "Tiempo total:",
    round(time.perf_counter() - inicio, 2),
    "segundos"
)
print("Estado: Evaluacion finalizada correctamente")

spark.stop()
