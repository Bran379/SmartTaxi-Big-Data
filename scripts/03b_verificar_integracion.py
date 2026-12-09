import os
import sys
import csv
import time
import socket

from pathlib import Path
from datetime import datetime
from pyspark.sql import SparkSession

BASE = Path(__file__).resolve().parents[1]

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

HDFS = "hdfs://localhost:9000/smarttaxi"

spark = (
    SparkSession.builder
    .appName("SmartTaxi_Integracion_HDFS")
    .master("local[2]")
    .config("spark.driver.memory", "1g")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.session.timeZone", "America/New_York")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

inicio = time.perf_counter()

print("\nSMARTTAXI BIG DATA")
print("INTEGRACION SPARK Y HADOOP HDFS")
print("Equipo:", socket.gethostname())
print("Fecha:", datetime.now())
print("Spark:", spark.version)
print("Modo:", spark.sparkContext.master)
print("Origen:", HDFS)

# Recuperacion de cantidades originales

with (BASE / "resultados/analytics/dataset_original.csv").open() as f:
    originales = {
        fila["archivo"]: int(fila["registros"])
        for fila in csv.DictReader(f)
    }

total = 0
resultados = []

# Lectura de registros desde HDFS

for archivo, esperado in originales.items():

    datos = spark.read.parquet(
        f"{HDFS}/raw/{archivo}"
    )

    cantidad = datos.count()
    total += cantidad

    coincide = cantidad == esperado

    print("\nArchivo:", archivo)
    print("Registros originales:", f"{esperado:,}")
    print("Registros en HDFS:", f"{cantidad:,}")
    print("Verificacion:", "Correcta" if coincide else "Error")

    if not coincide:
        raise RuntimeError("La cantidad de registros no coincide")

    resultados.append({
        "archivo": archivo,
        "registros_originales": esperado,
        "registros_hdfs": cantidad,
        "coincide": coincide
    })

# Resumen de registros

print("\nTOTAL DE REGISTROS EN HDFS")
print(f"{total:,}")

# Lectura del catalogo de zonas

zonas = spark.read.csv(
    f"{HDFS}/reference/taxi_zone_lookup.csv",
    header=True,
    inferSchema=False
)

cantidad_zonas = zonas.count()

print("\nEntradas del catalogo:", cantidad_zonas)

if cantidad_zonas != 265:
    raise RuntimeError("El catalogo no coincide con la inspeccion inicial")

# Muestra de viajes

datos = spark.read.parquet(
    f"{HDFS}/raw/yellow_tripdata_2025-01.parquet"
)

print("\nMUESTRA DE VIAJES LEIDOS DESDE HDFS")

datos.select(
    "tpep_pickup_datetime",
    "PULocationID",
    "DOLocationID",
    "trip_distance",
    "total_amount"
).show(10, truncate=False)

# Almacenamiento de resultados

salida = BASE / "resultados/analytics/verificacion_hdfs.csv"

with salida.open("w", newline="", encoding="utf-8") as f:

    escritor = csv.DictWriter(
        f,
        fieldnames=[
            "archivo",
            "registros_originales",
            "registros_hdfs",
            "coincide"
        ]
    )

    escritor.writeheader()
    escritor.writerows(resultados)

tiempo = time.perf_counter() - inicio

print("\nRESULTADO FINAL")
print("Total de viajes verificados:", f"{total:,}")
print("Tiempo de verificacion:", round(tiempo, 2), "segundos")
print("Archivo generado:", salida.name)
print("Estado: Integracion Spark y HDFS correcta")

spark.stop()
