#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/.."

PYTHON_BIN="${PYTHON_BIN:-python3.12}"

echo "SMARTTAXI BIG DATA"
echo "INSTALACION DE DEPENDENCIAS"

echo
echo "Entorno de procesamiento"

"$PYTHON_BIN" -m venv .venv

.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m pip check

echo
echo "Entorno de la aplicacion"

"$PYTHON_BIN" -m venv .venv-ui

.venv-ui/bin/python -m pip install \
    -r dashboard/requirements_dashboard.txt

.venv-ui/bin/python -m pip check

echo
echo "VERIFICACION"

.venv/bin/python -c \
"import pyspark; print('Spark:', pyspark.__version__)"

.venv-ui/bin/python -c \
"import streamlit; print('Streamlit:', streamlit.__version__)"

echo
echo "Estado: Instalacion finalizada correctamente"
