import csv

from pathlib import Path
from datetime import datetime

BASE = Path(__file__).resolve().parents[1]

carpeta = BASE / "resultados/calidad"

periodos = ["2025-01", "2025-02", "2025-03"]

resumen = []

print("SMARTTAXI BIG DATA")
print("RESUMEN GENERAL DE CALIDAD")
print("Fecha:", datetime.now())

for periodo in periodos:

    archivo = carpeta / f"calidad_{periodo}.csv"

    if not archivo.exists():
        raise FileNotFoundError(archivo)

    with archivo.open(encoding="utf-8") as f:
        filas = list(csv.DictReader(f))

    originales = sum(
        int(f["registros"]) for f in filas
    )

    validos = sum(
        int(f["registros"])
        for f in filas
        if f["motivo"] == "Valido"
    )

    excluidos = originales - validos

    porcentaje = validos / originales * 100

    pasajeros = sum(
        int(f["pasajeros_desconocidos"])
        for f in filas
    )

    distancias = sum(
        int(f["distancias_atipicas"])
        for f in filas
    )

    importes = sum(
        int(f["importes_atipicos"])
        for f in filas
    )

    resumen.append({
        "periodo": periodo,
        "originales": originales,
        "validos": validos,
        "excluidos": excluidos,
        "porcentaje_conservado": round(porcentaje, 2),
        "pasajeros_desconocidos": pasajeros,
        "distancias_atipicas": distancias,
        "importes_atipicos": importes
    })

    print("\nPeriodo:", periodo)
    print("Originales:", f"{originales:,}")
    print("Validos:", f"{validos:,}")
    print("Excluidos:", f"{excluidos:,}")
    print("Conservados:", round(porcentaje, 2), "%")

total_original = sum(f["originales"] for f in resumen)
total_valido = sum(f["validos"] for f in resumen)
total_excluido = sum(f["excluidos"] for f in resumen)

if total_original != 11198026:
    raise RuntimeError("El total original no coincide")

print("\nRESUMEN GLOBAL")
print("Periodos procesados:", len(resumen))
print("Registros originales:", f"{total_original:,}")
print("Registros validos:", f"{total_valido:,}")
print("Registros excluidos:", f"{total_excluido:,}")
print(
    "Porcentaje conservado:",
    round(total_valido / total_original * 100, 2),
    "%"
)

salida = carpeta / "resumen_calidad.csv"

with salida.open("w", newline="", encoding="utf-8") as f:

    escritor = csv.DictWriter(
        f,
        fieldnames=list(resumen[0].keys())
    )

    escritor.writeheader()
    escritor.writerows(resumen)

print("\nArchivo generado:", salida.name)
print("Estado: Resumen finalizado correctamente")
