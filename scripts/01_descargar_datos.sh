#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/.."

mkdir -p data/raw data/reference

BASE="https://d37ci6vzurychx.cloudfront.net"

echo "SMARTTAXI BIG DATA"
echo "DESCARGA DE DATOS"

descargar() {
    local URL="$1"
    local ARCHIVO="$2"

    if [ -s "$ARCHIVO" ]; then
        echo "Archivo existente: $ARCHIVO"
    else
        curl --fail --location --retry 3 \
            "$URL" -o "${ARCHIVO}.part"

        mv "${ARCHIVO}.part" "$ARCHIVO"
    fi
}

for MES in 01 02 03
do
    descargar \
        "$BASE/trip-data/yellow_tripdata_2025-${MES}.parquet" \
        "data/raw/yellow_tripdata_2025-${MES}.parquet"
done

descargar \
    "$BASE/misc/taxi_zone_lookup.csv" \
    "data/reference/taxi_zone_lookup.csv"

echo
ls -lh data/raw/
ls -lh data/reference/

echo
echo "Estado: Descarga finalizada correctamente"
