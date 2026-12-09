import os
import sys
import csv
import json
import time
import hashlib
import argparse
import statistics
import socket

from pathlib import Path
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BASE = Path(__file__).resolve().parents[1]

HDFS = "hdfs://localhost:9000/smarttaxi"

parser = argparse.ArgumentParser()

parser.add_argument(
    "--nucleos",
    type=int,
    required=True,
    choices=[1, 2, 4]
)

args = parser.parse_args()

NUCLEOS = args.nucleos
REPETICIONES = 3
ESPERADOS = 10972338

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

spark = (
    SparkSession.builder
    .appName(f"SmartTaxi_Benchmark_{NUCLEOS}")
    .master(f"local[{NUCLEOS}]")
    .config("spark.driver.memory", "1g")
    .config("spark.sql.shuffle.partitions", "16")
    .config("spark.sql.files.maxPartitionBytes", "16777216")
    .config("spark.sql.adaptive.enabled", "false")
    .config("spark.sql.session.timeZone", "America/New_York")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

carpeta = BASE / "resultados/benchmark"
carpeta.mkdir(parents=True, exist_ok=True)

try:

    print("\nSMARTTAXI BIG DATA")
    print("EXPERIMENTO DE ESCALABILIDAD")
    print("Equipo:", socket.gethostname())
    print("Fecha:", datetime.now())
    print("Spark:", spark.version)
    print("Modo:", spark.sparkContext.master)
    print("Memoria:", spark.conf.get("spark.driver.memory"))

    # Lectura del conjunto completo

    viajes = spark.read.parquet(
        f"{HDFS}/processed/viajes"
    ).select(
        "mes",
        "hora",
        "duracion_min"
    )

    print("\nRegistros esperados:", f"{ESPERADOS:,}")
    print("Particiones de lectura:", viajes.rdd.getNumPartitions())
    print("Repeticiones:", REPETICIONES)

    # Consulta identica para cada experimento

    def ejecutar_consulta():

        inicio = time.perf_counter()

        filas = (
            viajes.groupBy("mes", "hora")
            .agg(
                F.count("*").alias("viajes"),
                F.sum(
                    F.col("duracion_min").cast("decimal(12,3)")
                ).alias("duracion_total")
            )
            .orderBy("mes", "hora")
            .collect()
        )

        tiempo = time.perf_counter() - inicio

        total = sum(f["viajes"] for f in filas)

        if total != ESPERADOS:
            raise RuntimeError("El total procesado no coincide")

        # Firma para comprobar resultados equivalentes

        contenido = [
            [
                str(f["mes"]),
                f["hora"],
                f["viajes"],
                str(f["duracion_total"])
            ]
            for f in filas
        ]

        firma = hashlib.sha256(
            json.dumps(contenido).encode("utf-8")
        ).hexdigest()

        return tiempo, total, len(filas), firma

    # Calentamiento de Spark

    print("\nEJECUCION DE CALENTAMIENTO")

    calentamiento = ejecutar_consulta()

    print(
        "Tiempo de calentamiento:",
        round(calentamiento[0], 4),
        "segundos"
    )

    firma_esperada = calentamiento[3]

    resultados = []

    print("\nEXPERIMENTOS MEDIDOS")

    for repeticion in range(1, REPETICIONES + 1):

        tiempo, total, grupos, firma = ejecutar_consulta()

        if firma != firma_esperada:
            raise RuntimeError("Los resultados no coinciden")

        rendimiento = total / tiempo

        resultados.append({
            "nucleos": NUCLEOS,
            "repeticion": repeticion,
            "registros": total,
            "grupos": grupos,
            "tiempo_s": round(tiempo, 4),
            "registros_por_segundo": round(rendimiento, 2),
            "firma": firma
        })

        print("\nRepeticion:", repeticion)
        print("Registros:", f"{total:,}")
        print("Grupos generados:", grupos)
        print("Tiempo:", round(tiempo, 4), "segundos")
        print("Registros por segundo:", round(rendimiento, 2))
        print("Verificacion: Correcta")

    tiempos = [
        f["tiempo_s"] for f in resultados
    ]

    mediana = statistics.median(tiempos)

    salida = carpeta / f"benchmark_{NUCLEOS}_nucleos.csv"

    with salida.open(
        "w", newline="", encoding="utf-8"
    ) as f:

        escritor = csv.DictWriter(
            f,
            fieldnames=list(resultados[0].keys())
        )

        escritor.writeheader()
        escritor.writerows(resultados)

    print("\nRESULTADO FINAL")
    print("Nucleos configurados:", NUCLEOS)
    print("Tiempo promedio:", round(statistics.mean(tiempos), 4))
    print("Tiempo mediano:", round(mediana, 4))
    print("Tiempo minimo:", round(min(tiempos), 4))
    print("Tiempo maximo:", round(max(tiempos), 4))
    print("Registros procesados:", f"{ESPERADOS:,}")
    print("Firma:", firma_esperada)
    print("Archivo generado:", salida.name)
    print("Estado: Experimento finalizado correctamente")

finally:

    spark.stop()
