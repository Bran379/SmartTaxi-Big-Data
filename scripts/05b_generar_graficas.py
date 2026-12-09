from pathlib import Path

import pandas as pd
import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt

BASE = Path(__file__).resolve().parents[1]

DATOS = BASE / "resultados/analytics"
SALIDA = BASE / "resultados/graficas"

SALIDA.mkdir(parents=True, exist_ok=True)

plt.rcParams.update({
    "font.size": 11,
    "axes.spines.top": False,
    "axes.spines.right": False
})

AMARILLO = "#E5AB24"
AZUL = "#24476B"

def guardar(nombre):
    plt.tight_layout()
    plt.savefig(
        SALIDA / nombre,
        dpi=180,
        bbox_inches="tight"
    )
    plt.close()

    print("Grafica generada:", nombre)

print("SMARTTAXI BIG DATA")
print("GENERACION DE GRAFICAS\n")

# Viajes por mes

df = pd.read_csv(DATOS / "viajes_por_mes.csv")

plt.figure(figsize=(9, 5))

plt.bar(
    ["Enero", "Febrero", "Marzo"],
    df["viajes"] / 1000000,
    color=AMARILLO
)

plt.title("Viajes procesados por mes")
plt.ylabel("Millones de viajes")
plt.grid(axis="y", alpha=0.2)

guardar("01_viajes_por_mes.png")

# Demanda por horario

df = pd.read_csv(DATOS / "viajes_por_hora.csv")

plt.figure(figsize=(11, 5))

plt.bar(
    df["hora"],
    df["viajes"],
    color=AMARILLO
)

plt.title("Distribucion de viajes por hora")
plt.xlabel("Hora del dia")
plt.ylabel("Cantidad de viajes")
plt.xticks(range(24))
plt.grid(axis="y", alpha=0.2)

guardar("02_demanda_por_hora.png")

# Duracion promedio por horario

plt.figure(figsize=(11, 5))

plt.plot(
    df["hora"],
    df["duracion_promedio"],
    marker="o",
    color=AZUL
)

plt.title("Duracion promedio de los viajes por hora")
plt.xlabel("Hora del dia")
plt.ylabel("Duracion en minutos")
plt.xticks(range(24))
plt.grid(alpha=0.25)

guardar("03_duracion_por_hora.png")

# Viajes por dia de la semana

df = pd.read_csv(DATOS / "viajes_por_dia.csv")

orden = [
    "Lunes",
    "Martes",
    "Miercoles",
    "Jueves",
    "Viernes",
    "Sabado",
    "Domingo"
]

df = df.set_index("dia").reindex(orden)

plt.figure(figsize=(10, 5))

plt.bar(
    df.index,
    df["viajes_promedio_por_dia"],
    color=AZUL
)

plt.title("Promedio de viajes por dia de la semana")
plt.ylabel("Viajes promedio por dia")
plt.grid(axis="y", alpha=0.2)

guardar("04_viajes_por_dia.png")

# Actividad por distrito

df = pd.read_csv(
    DATOS / "viajes_por_distrito.csv"
).sort_values("viajes")

plt.figure(figsize=(9, 5))

plt.barh(
    df["distrito"],
    df["viajes"] / 1000000,
    color=AMARILLO
)

plt.title("Actividad por distrito de origen")
plt.xlabel("Millones de viajes")

guardar("05_viajes_por_distrito.png")

# Rutas mas frecuentes

df = pd.read_csv(
    DATOS / "rutas_frecuentes.csv"
).head(10)

df = df.sort_values("viajes")

rutas = (
    df["zona_origen"]
    + " a "
    + df["zona_destino"]
)

plt.figure(figsize=(12, 7))

plt.barh(
    rutas,
    df["viajes"],
    color=AZUL
)

plt.title("Las 10 rutas mas frecuentes")
plt.xlabel("Cantidad de viajes")

guardar("06_rutas_frecuentes.png")

# Evolucion diaria

df = pd.read_csv(DATOS / "evolucion_diaria.csv")

df["fecha"] = pd.to_datetime(df["fecha"])

plt.figure(figsize=(12, 5))

plt.plot(
    df["fecha"],
    df["viajes"],
    color=AZUL
)

plt.title("Evolucion diaria de la movilidad")
plt.xlabel("Fecha")
plt.ylabel("Cantidad de viajes")
plt.grid(alpha=0.2)
plt.gcf().autofmt_xdate()

guardar("07_evolucion_diaria.png")

print("\nRESULTADO FINAL")
print("Total de graficas: 7")
print("Carpeta:", SALIDA)
print("Estado: Visualizaciones generadas correctamente")
