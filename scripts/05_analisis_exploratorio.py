import os
import sys
import csv
import time
import socket

from pathlib import Path
from datetime import datetime
from pyspark.sql import SparkSession

BASE = Path(__file__).resolve().parents[1]
HDFS = "hdfs://localhost:9000/smarttaxi"

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

spark = (
    SparkSession.builder
    .appName("SmartTaxi_Analisis_Exploratorio")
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

carpeta = BASE / "resultados/analytics"
carpeta.mkdir(parents=True, exist_ok=True)

print("\nSMARTTAXI BIG DATA")
print("ANALISIS EXPLORATORIO DE MOVILIDAD")
print("Equipo:", socket.gethostname())
print("Fecha:", datetime.now())
print("Spark:", spark.version)
print("Modo:", spark.sparkContext.master)

# Lectura de datos procesados

ruta = f"{HDFS}/processed/viajes"

viajes = spark.read.parquet(ruta)

viajes.createOrReplaceTempView("viajes")

print("\nOrigen:", ruta)
print("Columnas disponibles:", len(viajes.columns))

# Funcion para ejecutar y exportar consultas

def analizar(titulo, nombre, consulta, muestra=10):

    comienzo = time.perf_counter()

    print("\n" + titulo)

    resultado = spark.sql(consulta)
    filas = resultado.collect()

    salida = carpeta / f"{nombre}.csv"

    with salida.open(
        "w", newline="", encoding="utf-8"
    ) as f:

        escritor = csv.writer(f)
        escritor.writerow(resultado.columns)

        for fila in filas:
            escritor.writerow(list(fila))

    print(" | ".join(resultado.columns))

    for fila in filas[:muestra]:
        print(" | ".join(str(v) for v in fila))

    print("Filas exportadas:", len(filas))
    print(
        "Tiempo:",
        round(time.perf_counter() - comienzo, 2),
        "segundos"
    )

    return filas

# Resumen mensual

mensual = analizar(
    "ANALISIS MENSUAL",
    "viajes_por_mes",
    """
    SELECT
        mes,
        COUNT(*) AS viajes,
        COUNT(DISTINCT TO_DATE(inicio_viaje))
            AS dias_observados,
        ROUND(
            COUNT(*) /
            COUNT(DISTINCT TO_DATE(inicio_viaje)), 2
        ) AS viajes_por_dia,
        ROUND(AVG(duracion_min), 2)
            AS duracion_promedio,
        ROUND(AVG(distancia_km), 2)
            AS distancia_promedio_km,
        ROUND(AVG(
            CASE WHEN NOT importe_atipico
            THEN importe_total END
        ), 2) AS importe_promedio_usd
    FROM viajes
    GROUP BY mes
    ORDER BY mes
    """
)

# Verificacion del volumen analizado

with (
    BASE / "resultados/calidad/resumen_calidad.csv"
).open(encoding="utf-8") as f:

    esperados = sum(
        int(fila["validos"])
        for fila in csv.DictReader(f)
    )

total = sum(fila["viajes"] for fila in mensual)

if total != esperados:
    raise RuntimeError("El volumen analizado no coincide")

print("\nRegistros analizados:", f"{total:,}")

# Distribucion por hora

horarios = analizar(
    "ANALISIS POR HORA",
    "viajes_por_hora",
    """
    SELECT
        hora,
        COUNT(*) AS viajes,
        ROUND(AVG(duracion_min), 2)
            AS duracion_promedio,
        ROUND(
            PERCENTILE_APPROX(duracion_min, 0.5, 1000),
            2
        ) AS duracion_mediana,
        ROUND(AVG(distancia_km), 2)
            AS distancia_promedio_km
    FROM viajes
    GROUP BY hora
    ORDER BY hora
    """,
    muestra=24
)

# Dia de la semana

analizar(
    "ANALISIS POR DIA DE LA SEMANA",
    "viajes_por_dia",
    """
    SELECT
        dia_semana,
        CASE dia_semana
            WHEN 1 THEN 'Domingo'
            WHEN 2 THEN 'Lunes'
            WHEN 3 THEN 'Martes'
            WHEN 4 THEN 'Miercoles'
            WHEN 5 THEN 'Jueves'
            WHEN 6 THEN 'Viernes'
            WHEN 7 THEN 'Sabado'
        END AS dia,
        COUNT(*) AS viajes,
        COUNT(DISTINCT TO_DATE(inicio_viaje))
            AS dias_observados,
        ROUND(
            COUNT(*) /
            COUNT(DISTINCT TO_DATE(inicio_viaje)), 2
        ) AS viajes_promedio_por_dia,
        ROUND(AVG(duracion_min), 2)
            AS duracion_promedio
    FROM viajes
    GROUP BY dia_semana
    ORDER BY dia_semana
    """
)

# Actividad por distrito

analizar(
    "ACTIVIDAD POR DISTRITO DE ORIGEN",
    "viajes_por_distrito",
    """
    SELECT
        borough_origen AS distrito,
        COUNT(*) AS viajes,
        ROUND(AVG(duracion_min), 2)
            AS duracion_promedio,
        ROUND(AVG(distancia_km), 2)
            AS distancia_promedio_km
    FROM viajes
    GROUP BY borough_origen
    ORDER BY viajes DESC
    """
)

# Zonas de origen mas frecuentes

analizar(
    "ZONAS CON MAYOR DEMANDA",
    "zonas_frecuentes",
    """
    SELECT
        origen_id,
        zona_origen,
        borough_origen,
        COUNT(*) AS viajes,
        ROUND(AVG(duracion_min), 2)
            AS duracion_promedio
    FROM viajes
    GROUP BY
        origen_id,
        zona_origen,
        borough_origen
    ORDER BY viajes DESC, origen_id
    LIMIT 20
    """
)

# Rutas mas frecuentes

analizar(
    "RUTAS MAS FRECUENTES",
    "rutas_frecuentes",
    """
    SELECT
        origen_id,
        destino_id,
        zona_origen,
        zona_destino,
        COUNT(*) AS viajes,
        ROUND(AVG(duracion_min), 2)
            AS duracion_promedio,
        ROUND(AVG(distancia_km), 2)
            AS distancia_promedio_km,
        ROUND(AVG(
            CASE WHEN NOT importe_atipico
            THEN importe_total END
        ), 2) AS importe_promedio_usd
    FROM viajes
    GROUP BY
        origen_id,
        destino_id,
        zona_origen,
        zona_destino
    ORDER BY viajes DESC, origen_id, destino_id
    LIMIT 20
    """
)

# Comparacion de dias laborales y fines de semana

analizar(
    "DIAS LABORALES Y FINES DE SEMANA",
    "tipo_dia",
    """
    SELECT
        CASE
            WHEN fin_semana = 1
            THEN 'Fin de semana'
            ELSE 'Lunes a viernes'
        END AS tipo_dia,
        COUNT(*) AS viajes,
        COUNT(DISTINCT TO_DATE(inicio_viaje))
            AS dias_observados,
        ROUND(
            COUNT(*) /
            COUNT(DISTINCT TO_DATE(inicio_viaje)), 2
        ) AS viajes_promedio_por_dia,
        ROUND(AVG(duracion_min), 2)
            AS duracion_promedio
    FROM viajes
    GROUP BY fin_semana
    """
)

# Evolucion diaria de la movilidad

analizar(
    "EVOLUCION DIARIA",
    "evolucion_diaria",
    """
    SELECT
        TO_DATE(inicio_viaje) AS fecha,
        COUNT(*) AS viajes,
        ROUND(AVG(duracion_min), 2)
            AS duracion_promedio
    FROM viajes
    GROUP BY TO_DATE(inicio_viaje)
    ORDER BY fecha
    """,
    muestra=5
)

# Identificacion de horarios relevantes

mayor_demanda = max(
    horarios,
    key=lambda fila: fila["viajes"]
)

menor_demanda = min(
    horarios,
    key=lambda fila: fila["viajes"]
)

mayor_duracion = max(
    horarios,
    key=lambda fila: fila["duracion_promedio"]
)

print("\nHALLAZGOS PRINCIPALES")

print(
    "Hora de mayor demanda:",
    mayor_demanda["hora"],
    "horas"
)

print(
    "Viajes en esa hora:",
    f'{mayor_demanda["viajes"]:,}'
)

print(
    "Hora de menor demanda:",
    menor_demanda["hora"],
    "horas"
)

print(
    "Hora con mayor duracion promedio:",
    mayor_duracion["hora"],
    "horas"
)

print(
    "Duracion promedio:",
    mayor_duracion["duracion_promedio"],
    "minutos"
)

print("\nRESULTADO FINAL")
print("Registros analizados:", f"{total:,}")
print("Archivos de resultados: 8")
print(
    "Tiempo de analisis:",
    round(time.perf_counter() - inicio, 2),
    "segundos"
)
print("Estado: Analisis exploratorio finalizado")

spark.stop()
