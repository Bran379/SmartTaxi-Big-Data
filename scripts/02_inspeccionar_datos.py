import os
import sys
import csv
import socket
import time

from pathlib import Path
from datetime import datetime
from pyspark.sql import SparkSession

BASE = Path(__file__).resolve().parents[1]

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

spark = (
    SparkSession.builder
    .appName("SmartTaxi_Inspeccion")
    .master("local[4]")
    .config("spark.driver.memory", "2g")
    .config("spark.sql.shuffle.partitions", "16")
    .config("spark.sql.session.timeZone", "America/New_York")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

inicio = time.perf_counter()

print("\nSMARTTAXI BIG DATA")
print("INSPECCION DEL DATASET")
print("Equipo:", socket.gethostname())
print("Fecha:", datetime.now())
print("Spark:", spark.version)
print("Modo:", spark.sparkContext.master)

# Identificacion de archivos

archivos = sorted(
    (BASE / "data/raw").glob("*.parquet")
)

if len(archivos) != 3:
    raise RuntimeError(
        "Se esperaban tres archivos Parquet"
    )

total_registros = 0
total_bytes = 0
resumen = []

# Inspeccion de cada mes

for archivo in archivos:

    df = spark.read.parquet("file:" + str(archivo))

    registros = df.count()
    columnas = len(df.columns)
    peso = archivo.stat().st_size

    total_registros += registros
    total_bytes += peso

    print("\nArchivo:", archivo.name)
    print("Registros:", f"{registros:,}")
    print("Columnas:", columnas)
    print("Tamano MiB:", round(peso / 1024**2, 2))

    resumen.append({
        "archivo": archivo.name,
        "registros": registros,
        "columnas": columnas,
        "tamano_mib": round(peso / 1024**2, 2)
    })

# Resumen de los datos originales

print("\nRESUMEN GENERAL")
print("Archivos:", len(archivos))
print("Total de registros:", f"{total_registros:,}")
print("Volumen total MiB:", round(total_bytes / 1024**2, 2))

# Almacenamiento del resumen

salida = BASE / "resultados/analytics/dataset_original.csv"

with salida.open("w", newline="", encoding="utf-8") as f:

    escritor = csv.DictWriter(
        f,
        fieldnames=[
            "archivo",
            "registros",
            "columnas",
            "tamano_mib"
        ]
    )

    escritor.writeheader()
    escritor.writerows(resumen)

print("Resumen guardado:", salida.name)

# Revision de la estructura

datos = spark.read.parquet(
    "file:" + str(archivos[0])
)

print("\nESTRUCTURA DEL DATASET DE ENERO")

datos.printSchema()

# Visualizacion de registros

print("\nMUESTRA DE VIAJES")

datos.select(
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "PULocationID",
    "DOLocationID",
    "total_amount"
).show(10, truncate=False)

# Lectura del catalogo de zonas

print("\nCATALOGO DE ZONAS")

zonas = spark.read.csv(
    "file:" + str(
        BASE / "data/reference/taxi_zone_lookup.csv"
    ),
    header=True,
    inferSchema=True
)

print("Total de zonas:", zonas.count())

zonas.show(10, truncate=False)

tiempo = time.perf_counter() - inicio

print("\nRESULTADO FINAL")
print("Tiempo de inspeccion:", round(tiempo, 2), "segundos")
print("Estado: Inspeccion finalizada correctamente")

spark.stop()
