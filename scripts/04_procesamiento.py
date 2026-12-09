import os
import sys
import csv
import time
import socket
import argparse

from pathlib import Path
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Configuracion del proyecto

BASE = Path(__file__).resolve().parents[1]
HDFS = "hdfs://localhost:9000/smarttaxi"

parser = argparse.ArgumentParser()
parser.add_argument(
    "--mes",
    required=True,
    choices=["01", "02", "03"]
)

args = parser.parse_args()
mes = args.mes

periodo = f"2025-{mes}"

fecha_inicio = f"2025-{mes}-01"
fecha_fin = f"2025-{int(mes)+1:02d}-01"

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

spark = (
    SparkSession.builder
    .appName(f"SmartTaxi_Procesamiento_{periodo}")
    .master("local[2]")
    .config("spark.driver.memory", "1g")
    .config("spark.sql.shuffle.partitions", "16")
    .config("spark.sql.files.maxPartitionBytes", "16777216")
    .config("spark.sql.session.timeZone", "America/New_York")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

inicio = time.perf_counter()

print("\nSMARTTAXI BIG DATA")
print("LIMPIEZA Y TRANSFORMACION")
print("Equipo:", socket.gethostname())
print("Fecha:", datetime.now())
print("Periodo:", periodo)
print("Spark:", spark.version)
print("Modo:", spark.sparkContext.master)

# Lectura desde HDFS

archivo = f"yellow_tripdata_{periodo}.parquet"

ruta_entrada = f"{HDFS}/raw/{archivo}"

datos = spark.read.parquet(ruta_entrada)

# Recuperacion de la cantidad original

with (BASE / "resultados/analytics/dataset_original.csv").open() as f:
    originales = {
        fila["archivo"]: int(fila["registros"])
        for fila in csv.DictReader(f)
    }

esperados = originales[archivo]

print("\nDATOS ORIGINALES")
print("Origen:", ruta_entrada)
print("Registros esperados:", f"{esperados:,}")
print("Columnas:", len(datos.columns))

# Seleccion de variables

df = datos.select(
    F.col("VendorID").alias("vendor_id"),
    F.col("tpep_pickup_datetime").alias("inicio_viaje"),
    F.col("tpep_dropoff_datetime").alias("fin_viaje"),
    F.col("passenger_count").alias("pasajeros"),
    F.col("trip_distance").alias("distancia_millas"),
    F.col("PULocationID").alias("origen_id"),
    F.col("DOLocationID").alias("destino_id"),
    F.col("fare_amount").alias("tarifa"),
    F.col("tip_amount").alias("propina"),
    F.col("total_amount").alias("importe_total")
)

# Calculo de la duracion

df = df.withColumn(
    "duracion_min",
    (
        F.col("fin_viaje").cast("timestamp").cast("long")
        -
        F.col("inicio_viaje").cast("timestamp").cast("long")
    ) / 60.0
)

# Identificacion de valores inconsistentes

df = (
    df.withColumn(
        "pasajeros_desconocidos",
        F.col("pasajeros").isNull()
        | (F.col("pasajeros") <= 0)
    )
    .withColumn(
        "distancia_atipica",
        F.col("distancia_millas").isNull()
        | F.isnan("distancia_millas")
        | (F.col("distancia_millas") <= 0)
        | (F.col("distancia_millas") > 100)
    )
    .withColumn(
        "importe_atipico",
        F.col("importe_total").isNull()
        | F.isnan("importe_total")
        | (F.col("importe_total") < 0)
    )
)

# Lectura del catalogo de zonas

zonas = spark.read.csv(
    f"{HDFS}/reference/taxi_zone_lookup.csv",
    header=True,
    inferSchema=False
).select(
    F.col("LocationID").cast("int").alias("id"),
    F.col("Borough").alias("borough"),
    F.col("Zone").alias("zona")
)

if zonas.count() != zonas.select("id").distinct().count():
    raise RuntimeError("El catalogo contiene identificadores repetidos")

origen = zonas.select(
    F.col("id").alias("origen_id"),
    F.col("borough").alias("borough_origen"),
    F.col("zona").alias("zona_origen")
)

destino = zonas.select(
    F.col("id").alias("destino_id"),
    F.col("borough").alias("borough_destino"),
    F.col("zona").alias("zona_destino")
)

# Integracion del catalogo con los viajes

df = df.join(
    F.broadcast(origen),
    on="origen_id",
    how="left"
)

df = df.join(
    F.broadcast(destino),
    on="destino_id",
    how="left"
)

# Clasificacion de la calidad del registro

df = df.withColumn(
    "motivo",
    F.when(
        F.col("inicio_viaje").isNull()
        | F.col("fin_viaje").isNull(),
        "Fechas nulas"
    )
    .when(
        (F.col("inicio_viaje") <
         F.lit(fecha_inicio).cast("timestamp_ntz"))
        |
        (F.col("inicio_viaje") >=
         F.lit(fecha_fin).cast("timestamp_ntz")),
        "Fecha fuera del periodo"
    )
    .when(
        F.col("duracion_min") < 1,
        "Duracion menor a 1 minuto"
    )
    .when(
        F.col("duracion_min") > 180,
        "Duracion mayor a 180 minutos"
    )
    .when(
        F.col("zona_origen").isNull()
        | F.col("zona_destino").isNull()
        | (~F.col("origen_id").between(1, 263))
        | (~F.col("destino_id").between(1, 263)),
        "Zona desconocida"
    )
    .otherwise("Valido")
)

# Resumen de calidad

calidad = df.groupBy("motivo").agg(
    F.count("*").alias("registros"),
    F.sum(
        F.col("pasajeros_desconocidos").cast("long")
    ).alias("pasajeros_desconocidos"),
    F.sum(
        F.col("distancia_atipica").cast("long")
    ).alias("distancias_atipicas"),
    F.sum(
        F.col("importe_atipico").cast("long")
    ).alias("importes_atipicos")
).orderBy("motivo").collect()

total = sum(fila["registros"] for fila in calidad)

validos = sum(
    fila["registros"]
    for fila in calidad
    if fila["motivo"] == "Valido"
)

if total != esperados:
    raise RuntimeError("El total no coincide con los registros originales")

if validos == 0:
    raise RuntimeError("No se encontraron viajes validos")

excluidos = total - validos

print("\nRESULTADOS DE CALIDAD")

for fila in calidad:
    print(
        fila["motivo"] + ":",
        f'{fila["registros"]:,}'
    )

print("\nRESUMEN DE LIMPIEZA")
print("Registros originales:", f"{total:,}")
print("Registros validos:", f"{validos:,}")
print("Registros excluidos:", f"{excluidos:,}")
print("Porcentaje conservado:", round(validos/total*100, 2), "%")

print("\nINCONSISTENCIAS ADICIONALES")
print(
    "Pasajeros desconocidos:",
    sum(f["pasajeros_desconocidos"] for f in calidad)
)
print(
    "Distancias atipicas:",
    sum(f["distancias_atipicas"] for f in calidad)
)
print(
    "Importes atipicos:",
    sum(f["importes_atipicos"] for f in calidad)
)

# Transformacion de registros validos

limpio = df.filter(
    F.col("motivo") == "Valido"
).drop("motivo")

limpio = (
    limpio.withColumn(
        "hora",
        F.hour("inicio_viaje")
    )
    .withColumn(
        "dia_semana",
        F.dayofweek("inicio_viaje")
    )
    .withColumn(
        "dia_mes",
        F.dayofmonth("inicio_viaje")
    )
    .withColumn(
        "fin_semana",
        F.when(
            F.col("dia_semana").isin(1, 7), 1
        ).otherwise(0)
    )
    .withColumn(
        "hora_pico",
        F.when(
            F.col("hora").between(7, 9)
            | F.col("hora").between(16, 19),
            1
        ).otherwise(0)
    )
    .withColumn(
        "distancia_km",
        F.when(
            ~F.col("distancia_atipica"),
            F.round(F.col("distancia_millas") * 1.609344, 3)
        )
    )
    .withColumn(
        "duracion_min",
        F.round("duracion_min", 3)
    )
)

# Almacenamiento de datos procesados

ruta_salida = (
    f"{HDFS}/processed/viajes/mes={periodo}"
)

print("\nALMACENAMIENTO DE DATOS PROCESADOS")
print("Destino:", ruta_salida)

limpio.write \
    .mode("overwrite") \
    .option("compression", "snappy") \
    .option("maxRecordsPerFile", 500000) \
    .parquet(ruta_salida)

# Verificacion de la escritura

procesados = spark.read.parquet(ruta_salida)

guardados = procesados.count()

if guardados != validos:
    raise RuntimeError("La cantidad almacenada no coincide")

print("Registros almacenados:", f"{guardados:,}")
print("Variables generadas:", len(procesados.columns))

print("\nMUESTRA DE VIAJES PROCESADOS")

procesados.select(
    "zona_origen",
    "zona_destino",
    "duracion_min",
    "distancia_km",
    "hora",
    "dia_semana",
    "hora_pico"
).show(10, truncate=False)

# Generacion del reporte de calidad

carpeta = BASE / "resultados/calidad"
carpeta.mkdir(parents=True, exist_ok=True)

reporte = carpeta / f"calidad_{periodo}.csv"

with reporte.open("w", newline="", encoding="utf-8") as f:

    escritor = csv.DictWriter(
        f,
        fieldnames=[
            "periodo",
            "motivo",
            "registros",
            "pasajeros_desconocidos",
            "distancias_atipicas",
            "importes_atipicos"
        ]
    )

    escritor.writeheader()

    for fila in calidad:
        escritor.writerow({
            "periodo": periodo,
            **fila.asDict()
        })

tiempo = round(time.perf_counter() - inicio, 2)

print("\nRESULTADO FINAL")
print("Periodo:", periodo)
print("Registros originales:", f"{total:,}")
print("Registros procesados:", f"{guardados:,}")
print("Registros excluidos:", f"{excluidos:,}")
print("Tiempo de procesamiento:", tiempo, "segundos")
print("Reporte generado:", reporte.name)
print("Estado: Procesamiento finalizado correctamente")

spark.stop()
