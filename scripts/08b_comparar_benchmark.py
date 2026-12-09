from pathlib import Path

import pandas as pd
import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt

BASE = Path(__file__).resolve().parents[1]

DATOS = BASE / "resultados/benchmark"
GRAFICAS = BASE / "resultados/graficas"

GRAFICAS.mkdir(parents=True, exist_ok=True)

print("SMARTTAXI BIG DATA")
print("COMPARACION DE ESCALABILIDAD")

# Lectura de los experimentos

datos = pd.concat(
    [
        pd.read_csv(DATOS / f"benchmark_{n}_nucleos.csv")
        for n in [1, 2, 4]
    ],
    ignore_index=True
)

if len(datos) != 9:
    raise RuntimeError("Se esperaban nueve mediciones")

if datos["firma"].nunique() != 1:
    raise RuntimeError("Las consultas produjeron resultados distintos")

if not (datos["registros"] == 10972338).all():
    raise RuntimeError("Los volumenes procesados no coinciden")

conteos = datos.groupby("nucleos")["repeticion"].nunique()

if conteos.to_dict() != {1: 3, 2: 3, 4: 3}:
    raise RuntimeError("Las repeticiones no coinciden")

# Consolidacion de tiempos

resumen = datos.groupby(
    "nucleos", as_index=False
).agg(
    registros=("registros", "first"),
    tiempo_promedio_s=("tiempo_s", "mean"),
    tiempo_mediano_s=("tiempo_s", "median"),
    tiempo_minimo_s=("tiempo_s", "min"),
    tiempo_maximo_s=("tiempo_s", "max"),
    desviacion_s=("tiempo_s", "std")
)

base = resumen.loc[
    resumen["nucleos"] == 1,
    "tiempo_mediano_s"
].iloc[0]

resumen["speedup"] = (
    base / resumen["tiempo_mediano_s"]
)

resumen["eficiencia_pct"] = (
    resumen["speedup"] / resumen["nucleos"] * 100
)

resumen["registros_por_segundo"] = (
    resumen["registros"] /
    resumen["tiempo_mediano_s"]
)

resumen = resumen.round(4)

resumen.to_csv(
    DATOS / "resumen_benchmark.csv",
    index=False
)

print("\nRESULTADOS GENERALES")

print(
    resumen[
        [
            "nucleos",
            "tiempo_mediano_s",
            "speedup",
            "eficiencia_pct",
            "registros_por_segundo"
        ]
    ].to_string(index=False)
)

mejor = resumen.loc[
    resumen["tiempo_mediano_s"].idxmin()
]

print("\nMEJOR CONFIGURACION")
print("Nucleos:", int(mejor["nucleos"]))
print("Tiempo mediano:", mejor["tiempo_mediano_s"])
print("Speedup:", mejor["speedup"])
print("Eficiencia:", mejor["eficiencia_pct"], "%")

print("\nVERIFICACION")
print("Registros procesados por consulta: 10,972,338")
print("Resultados equivalentes: Correcto")

# Configuracion visual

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
        GRAFICAS / nombre,
        dpi=180,
        bbox_inches="tight"
    )

    plt.close()

    print("Grafica generada:", nombre)

# Comparacion de tiempos

plt.figure(figsize=(9, 5))

barras = plt.bar(
    resumen["nucleos"].astype(str),
    resumen["tiempo_mediano_s"],
    color=AMARILLO
)

plt.bar_label(barras, fmt="%.2f s", padding=4)

plt.title("Tiempo de procesamiento con Spark")
plt.xlabel("Hilos de procesamiento")
plt.ylabel("Tiempo mediano en segundos")
plt.grid(axis="y", alpha=0.2)
plt.margins(y=0.15)

guardar("11_benchmark_tiempos.png")

# Comparacion del speedup

plt.figure(figsize=(9, 5))

plt.plot(
    resumen["nucleos"],
    resumen["speedup"],
    marker="o",
    linewidth=2,
    color=AZUL,
    label="Speedup observado"
)

plt.plot(
    [1, 2, 4],
    [1, 2, 4],
    linestyle="--",
    color="gray",
    label="Speedup ideal"
)

plt.title("Aceleracion del procesamiento paralelo")
plt.xlabel("Hilos de procesamiento")
plt.ylabel("Speedup")
plt.xticks([1, 2, 4])
plt.legend()
plt.grid(alpha=0.2)

guardar("12_benchmark_speedup.png")

# Comparacion de eficiencia

plt.figure(figsize=(9, 5))

barras = plt.bar(
    resumen["nucleos"].astype(str),
    resumen["eficiencia_pct"],
    color=AZUL
)

plt.bar_label(barras, fmt="%.2f%%", padding=4)

plt.axhline(
    100,
    color="gray",
    linestyle="--",
    label="Eficiencia ideal"
)

plt.title("Eficiencia del procesamiento paralelo")
plt.xlabel("Hilos de procesamiento")
plt.ylabel("Eficiencia (%)")
plt.legend()
plt.grid(axis="y", alpha=0.2)
plt.margins(y=0.15)

guardar("13_benchmark_eficiencia.png")

print("\nRESULTADO FINAL")
print("Configuraciones evaluadas: 3")
print("Mediciones realizadas: 9")
print("Graficas generadas: 3")
print("Estado: Comparacion finalizada correctamente")
