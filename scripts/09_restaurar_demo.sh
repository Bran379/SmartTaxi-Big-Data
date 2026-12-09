#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/.."

HDFS_BASE="${SMARTTAXI_HDFS:-hdfs://localhost:9000/smarttaxi}"
HDFS_BASE="${HDFS_BASE%/}"

echo "SMARTTAXI BIG DATA"
echo "RESTAURACION DE LA DEMOSTRACION"
echo "Destino: $HDFS_BASE"

hdfs dfs -mkdir -p \
    "$HDFS_BASE/models" \
    "$HDFS_BASE/analytics" \
    "$HDFS_BASE/reference" \
    "$HDFS_BASE/processed/modelado"

restaurar() {

    local ORIGEN="$1"
    local DESTINO="$2"

    if [ ! -e "$ORIGEN" ]; then
        echo "Archivo no encontrado: $ORIGEN"
        exit 1
    fi

    if hdfs dfs -test -e "$DESTINO"; then
        echo "Ya existe, no se modifica: $DESTINO"
    else
        hdfs dfs -put "$ORIGEN" "$DESTINO"
        echo "Restaurado: $DESTINO"
    fi
}

for MODELO in gbt lineal random_forest
do
    restaurar \
        "modelos/$MODELO" \
        "$HDFS_BASE/models/$MODELO"
done

restaurar \
    "data/hdfs_snapshot/analytics/referencia_rutas" \
    "$HDFS_BASE/analytics/referencia_rutas"

restaurar \
    "data/hdfs_snapshot/analytics/referencia_global" \
    "$HDFS_BASE/analytics/referencia_global"

restaurar \
    "data/hdfs_snapshot/processed/modelado/validacion" \
    "$HDFS_BASE/processed/modelado/validacion"

restaurar \
    "data/reference/taxi_zone_lookup.csv" \
    "$HDFS_BASE/reference/taxi_zone_lookup.csv"

echo
echo "MODELOS DISPONIBLES"

hdfs dfs -ls "$HDFS_BASE/models"

echo
echo "REFERENCIAS DISPONIBLES"

hdfs dfs -ls "$HDFS_BASE/analytics"

echo
echo "Estado: Restauracion finalizada correctamente"
