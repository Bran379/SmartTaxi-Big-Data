#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/.."

PY=".venv/bin/python"

if [ ! -x "$PY" ]; then
    echo "Primero instala las dependencias"
    exit 1
fi

export HADOOP_CONF_DIR="${HADOOP_CONF_DIR:-$HADOOP_HOME/etc/hadoop}"
export SPARK_LOCAL_DIRS="$HOME/smarttaxi_tmp"
export SMARTTAXI_HDFS="hdfs://localhost:9000/smarttaxi"

mkdir -p "$SPARK_LOCAL_DIRS"
mkdir -p logs resultados/analytics resultados/calidad
mkdir -p resultados/modelado resultados/metrics
mkdir -p resultados/predictions resultados/benchmark
mkdir -p resultados/graficas

# Proteccion de datos existentes

hdfs dfs -ls hdfs://localhost:9000/ > /dev/null

if hdfs dfs -test -e "$SMARTTAXI_HDFS"; then
    echo "El directorio /smarttaxi ya existe en HDFS"
    echo "Utiliza una instalacion limpia para reproducir el pipeline"
    exit 1
fi

INICIO=$(date +%s)

echo "SMARTTAXI BIG DATA"
echo "EJECUCION COMPLETA DEL PIPELINE"

# Etapa 1: Verificacion y descarga

"$PY" scripts/00_verificar_entorno.py

bash scripts/01_descargar_datos.sh

# Etapa 2: Inspeccion e ingesta

"$PY" scripts/02_inspeccionar_datos.py

bash scripts/03_ingesta_hdfs.sh

"$PY" scripts/03b_verificar_integracion.py

# Etapa 3: Procesamiento

for MES in 01 02 03
do
    "$PY" scripts/04_procesamiento.py --mes "$MES"
done

"$PY" scripts/04b_resumen_calidad.py

# Etapa 4: Analisis exploratorio

"$PY" scripts/05_analisis_exploratorio.py

"$PY" scripts/05b_generar_graficas.py

for NOMBRE in \
    viajes_por_mes \
    viajes_por_hora \
    viajes_por_dia \
    viajes_por_distrito \
    zonas_frecuentes \
    rutas_frecuentes \
    tipo_dia \
    evolucion_diaria
do
    hdfs dfs -put -f \
        "resultados/analytics/${NOMBRE}.csv" \
        /smarttaxi/analytics/
done

# Etapa 5: Preparacion para Machine Learning

for CONJUNTO in referencia entrenamiento validacion
do
    "$PY" scripts/06_preparar_modelado.py \
        --conjunto "$CONJUNTO"
done

# Etapa 6: Entrenamiento y comparacion

for MODELO in baseline lineal random_forest gbt
do
    "$PY" scripts/06b_entrenar_modelos.py \
        --modelo "$MODELO"
done

"$PY" scripts/06c_comparar_modelos.py

# Etapa 7: Evaluacion final

"$PY" scripts/06_preparar_modelado.py --conjunto prueba

"$PY" scripts/07_evaluacion_final.py

hdfs dfs -mkdir -p /smarttaxi/analytics/metricas

hdfs dfs -put -f \
    resultados/metrics/comparacion_modelos.csv \
    resultados/metrics/evaluacion_final.csv \
    resultados/metrics/modelo_seleccionado.json \
    /smarttaxi/analytics/metricas/

# Etapa 8: Experimentos de rendimiento

for NUCLEOS in 1 2 4
do
    "$PY" scripts/08_benchmark.py --nucleos "$NUCLEOS"
done

"$PY" scripts/08b_comparar_benchmark.py

hdfs dfs -mkdir -p /smarttaxi/analytics/benchmark

hdfs dfs -put -f \
    resultados/benchmark/*.csv \
    /smarttaxi/analytics/benchmark/

# Etapa 9: Verificacion del almacenamiento

hdfs fsck /smarttaxi

FIN=$(date +%s)

echo
echo "RESULTADO FINAL"
echo "Tiempo total: $((FIN-INICIO)) segundos"
echo "Estado: Pipeline finalizado correctamente"
