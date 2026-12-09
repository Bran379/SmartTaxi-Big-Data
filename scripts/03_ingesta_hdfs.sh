#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/.."

HDFS_BASE="/smarttaxi"

echo "SMARTTAXI BIG DATA"
echo "INGESTA DE DATOS EN HDFS"
echo "Equipo: $(hostname)"
echo "Fecha: $(date)"

INICIO=$(date +%s)

# Creacion de directorios

hdfs dfs -mkdir -p \
    "$HDFS_BASE/raw" \
    "$HDFS_BASE/reference" \
    "$HDFS_BASE/processed" \
    "$HDFS_BASE/analytics" \
    "$HDFS_BASE/models" \
    "$HDFS_BASE/predictions"

# Transferencia y verificacion

subir_archivo() {

    ORIGEN="$1"
    DESTINO="$2/$(basename "$ORIGEN")"

    echo
    echo "Archivo: $(basename "$ORIGEN")"

    if hdfs dfs -test -e "$DESTINO"; then
        echo "El archivo ya existe en HDFS"
    else
        hdfs dfs -put "$ORIGEN" "$DESTINO"
        echo "Archivo almacenado correctamente"
    fi

    LOCAL_BYTES=$(stat -c '%s' "$ORIGEN")
    HDFS_BYTES=$(hdfs dfs -stat '%b' "$DESTINO")

    echo "Bytes locales: $LOCAL_BYTES"
    echo "Bytes en HDFS: $HDFS_BYTES"

    if [ "$LOCAL_BYTES" = "$HDFS_BYTES" ]; then
        echo "Verificacion de tamano: Correcta"
    else
        echo "Error: Los tamanos no coinciden"
        exit 1
    fi
}

# Ingesta de los tres meses

for MES in 01 02 03
do
    subir_archivo \
        "data/raw/yellow_tripdata_2025-${MES}.parquet" \
        "$HDFS_BASE/raw"
done

# Ingesta del catalogo

subir_archivo \
    "data/reference/taxi_zone_lookup.csv" \
    "$HDFS_BASE/reference"

echo
echo "ARCHIVOS ALMACENADOS"

hdfs dfs -ls "$HDFS_BASE/raw"
hdfs dfs -ls "$HDFS_BASE/reference"

echo
echo "VOLUMEN DE ALMACENAMIENTO"

hdfs dfs -du -h "$HDFS_BASE"

FIN=$(date +%s)

echo
echo "RESULTADO FINAL"
echo "Tiempo de ingesta: $((FIN-INICIO)) segundos"
echo "Estado: Ingesta finalizada correctamente"
