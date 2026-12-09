#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/.."

export SMARTTAXI_SPARK_PYTHON="$PWD/.venv/bin/python"

export SMARTTAXI_HDFS="${SMARTTAXI_HDFS:-hdfs://localhost:9000/smarttaxi}"

export HADOOP_CONF_DIR="${HADOOP_CONF_DIR:-$HADOOP_HOME/etc/hadoop}"

export SPARK_LOCAL_DIRS="$HOME/smarttaxi_tmp"

mkdir -p "$SPARK_LOCAL_DIRS"

if [ ! -x ".venv/bin/python" ] || \
   [ ! -x ".venv-ui/bin/python" ]; then

    echo "Primero instala las dependencias"
    exit 1
fi

echo "SMARTTAXI BIG DATA"
echo "INICIO DE LA APLICACION"

exec .venv-ui/bin/python \
    -m streamlit run dashboard/app.py \
    --server.address 127.0.0.1 \
    --server.port "${SMARTTAXI_PORT:-8501}" \
    --server.headless true
