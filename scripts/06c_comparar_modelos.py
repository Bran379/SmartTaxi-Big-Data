import json
from pathlib import Path

import pandas as pd
import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt

BASE = Path(__file__).resolve().parents[1]

METRICAS = BASE / "resultados/metrics"
GRAFICAS = BASE / "resultados/graficas"

GRAFICAS.mkdir(parents=True, exist_ok=True)

print("SMARTTAXI BIG DATA")
print("COMPARACION DE MODELOS PREDICTIVOS")

# Lectura de metricas

archivos = [
    "metricas_baseline.csv",
    "metricas_lineal.csv",
    "metricas_random_forest.csv",
    "metricas_gbt.csv"
]

resultados = pd.concat(
    [
        pd.read_csv(METRICAS / archivo)
        for archivo in archivos
    ],
    ignore_index=True
)

if len(resultados) != 5:
    raise RuntimeError("Se esperaban cinco modelos")

if resultados["registros_validacion"].nunique() != 1:
    raise RuntimeError("Los conjuntos de validacion no coinciden")

# Ordenamiento por error

resultados = resultados.sort_values(
    ["mae", "rmse"]
).reset_index(drop=True)

mejor = resultados.iloc[0]

global_mae = resultados.loc[
    resultados["modelo"] == "Promedio_global",
    "mae"
].iloc[0]

ruta_mae = resultados.loc[
    resultados["modelo"] == "Promedio_por_ruta",
    "mae"
].iloc[0]

resultados["mejora_vs_global_pct"] = (
    (global_mae - resultados["mae"])
    / global_mae * 100
).round(2)

resultados["mejora_vs_ruta_pct"] = (
    (ruta_mae - resultados["mae"])
    / ruta_mae * 100
).round(2)

print("\nCOMPARACION GENERAL")

columnas = [
    "modelo",
    "mae",
    "rmse",
    "r2",
    "tiempo_entrenamiento_s"
]

print(
    resultados[columnas].to_string(index=False)
)

print("\nMODELO SELECCIONADO")
print("Modelo:", mejor["modelo"])
print("MAE:", mejor["mae"], "minutos")
print("RMSE:", mejor["rmse"], "minutos")
print("R2:", mejor["r2"])

print(
    "Mejora frente al promedio global:",
    round((global_mae - mejor["mae"]) / global_mae * 100, 2),
    "%"
)

print(
    "Mejora frente al promedio por ruta:",
    round((ruta_mae - mejor["mae"]) / ruta_mae * 100, 2),
    "%"
)

# Exportacion de resultados

resultados.to_csv(
    METRICAS / "comparacion_modelos.csv",
    index=False
)

seleccion = {
    "modelo": str(mejor["modelo"]),
    "criterio": "Menor MAE en validacion",
    "mae_validacion": float(mejor["mae"]),
    "rmse_validacion": float(mejor["rmse"]),
    "r2_validacion": float(mejor["r2"]),
    "registros_validacion": int(
        mejor["registros_validacion"]
    )
}

with (METRICAS / "modelo_seleccionado.json").open(
    "w", encoding="utf-8"
) as f:

    json.dump(seleccion, f, indent=4)

# Nombres para las graficas

nombres = {
    "Promedio_global": "Promedio global",
    "Promedio_por_ruta": "Promedio por ruta",
    "lineal": "Regresion lineal",
    "random_forest": "Random Forest",
    "gbt": "Gradient Boosted Trees"
}

resultados["nombre"] = resultados["modelo"].map(nombres)

plt.rcParams.update({
    "font.size": 11,
    "axes.spines.top": False,
    "axes.spines.right": False
})

def graficar(columna, titulo, etiqueta, archivo, mayor=False):

    datos = resultados.sort_values(
        columna,
        ascending=not mayor
    )

    plt.figure(figsize=(10, 5))

    colores = [
        "#E5AB24" if modelo == mejor["modelo"]
        else "#24476B"
        for modelo in datos["modelo"]
    ]

    barras = plt.barh(
        datos["nombre"],
        datos[columna],
        color=colores
    )

    plt.gca().invert_yaxis()

    plt.bar_label(
        barras,
        fmt="%.4f",
        padding=5
    )

    plt.title(titulo)
    plt.xlabel(etiqueta)
    plt.grid(axis="x", alpha=0.2)
    plt.margins(x=0.15)
    plt.tight_layout()

    plt.savefig(
        GRAFICAS / archivo,
        dpi=180,
        bbox_inches="tight"
    )

    plt.close()

    print("Grafica generada:", archivo)

print("\nVISUALIZACIONES")

graficar(
    "mae",
    "Comparacion del error absoluto promedio",
    "MAE en minutos",
    "08_comparacion_mae.png"
)

graficar(
    "rmse",
    "Comparacion del error cuadratico medio",
    "RMSE en minutos",
    "09_comparacion_rmse.png"
)

graficar(
    "r2",
    "Comparacion del coeficiente de determinacion",
    "R2",
    "10_comparacion_r2.png",
    mayor=True
)

print("\nRESULTADO FINAL")
print("Modelos comparados:", len(resultados))
print("Archivos de metricas generados: 2")
print("Graficas generadas: 3")
print("Estado: Comparacion finalizada correctamente")
