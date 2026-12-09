# Ejecución de SmartTaxi Big Data

[Volver al inicio](../README.md) · [Instalación](manual_instalacion.md)

Ejecutar los comandos desde la raíz del repositorio, con Java, Hadoop y los dos entornos Python preparados.

```bash
export HADOOP_CONF_DIR="${HADOOP_CONF_DIR:-$HADOOP_HOME/etc/hadoop}"
export SPARK_LOCAL_DIRS="$HOME/smarttaxi_tmp"
mkdir -p "$SPARK_LOCAL_DIRS"
jps
hdfs dfsadmin -safemode get
```

Si HDFS no está iniciado, inicia NameNode y DataNode según el manual de instalación. No formatees almacenamiento existente.

## Modalidad A: demostración rápida

Los resultados, modelos entrenados y datos de referencia están incluidos. No se necesita descargar los tres meses de viajes ni volver a entrenar.

```bash
export SMARTTAXI_HDFS=hdfs://localhost:9000/smarttaxi_demo
bash scripts/09_restaurar_demo.sh
.venv/bin/python -u dashboard/predictor.py --verificar
bash scripts/10_iniciar_dashboard.sh
```

Usa un directorio HDFS nuevo para garantizar que la restauración use los archivos del repositorio. El restaurador omite rutas que ya existen, no verifica que sus contenidos sean idénticos.

Abre http://localhost:8501. Si el puerto está ocupado, ejecuta `export SMARTTAXI_PORT=8502` antes de iniciar y abre http://localhost:8502.

### Pruebas del predictor

| Origen | Destino | Día | Hora | Estimación |
|---|---|---|---|---:|
| East Chelsea (68) | Midtown Center (161) | Domingo | 17:00 | 14.90 min |
| Seaport (209) | Midtown North (163) | Domingo | 17:00 | 20.33 min |

También se comprobaron ambos casos a las 15:00: 14.80 y 20.15 min. La hora es local de Nueva York. Para cerrar la aplicación utiliza Ctrl+C en la terminal donde se ejecuta.

## Modalidad B: reproducción completa

Recomendación: trabajar en una copia del repositorio y con una instalación HDFS independiente o vacía en la que no exista `/smarttaxi`. El script usa esa ruta fija y se detiene si ya existe. No elimines el directorio original para permitir la ejecución.

```bash
mkdir -p logs
set -o pipefail
bash scripts/11_ejecutar_pipeline.sh 2>&1 | tee logs/pipeline_reproduccion.txt
```

El pipeline descarga los tres archivos originales, inspecciona, almacena en HDFS, limpia los registros, calcula indicadores, construye referencias históricas, entrena y compara los modelos, evalúa marzo y realiza las pruebas de rendimiento. Los resultados locales se regeneran; conserva una copia de los originales para comparar.

| Script | Función |
|---|---|
| `00_verificar_entorno.py` | Verifica el entorno de Spark |
| `01_descargar_datos.sh` | Descarga los archivos originales |
| `02_inspeccionar_datos.py` | Inspecciona datos de entrada |
| `03_ingesta_hdfs.sh`, `03b_verificar_integracion.py` | Almacenamiento y comprobación HDFS |
| `04_procesamiento.py --mes 01/02/03` | Procesamiento de cada mes (un argumento por ejecución) |
| `04b_resumen_calidad.py` | Resumen de calidad |
| `05_analisis_exploratorio.py`, `05b_generar_graficas.py` | Análisis y visualización |
| `06_preparar_modelado.py --conjunto ...` | Referencia, entrenamiento, validación y prueba |
| `06b_entrenar_modelos.py --modelo ...` | Baseline, lineal, Random Forest y GBT |
| `06c_comparar_modelos.py` | Comparación de métodos |
| `07_evaluacion_final.py` | Evaluación independiente de marzo |
| `08_benchmark.py --nucleos 1/2/4` | Comparación de paralelismo local (una configuración por ejecución) |
| `08b_comparar_benchmark.py` | Resumen de rendimiento |

Para abrir la aplicación después del pipeline:

```bash
export SMARTTAXI_HDFS=hdfs://localhost:9000/smarttaxi
bash scripts/10_iniciar_dashboard.sh
```

El predictor utiliza específicamente GBT. Si al reproducir los experimentos se selecciona otro modelo, verifica la correspondencia entre el modelo evaluado y el que usa el dashboard antes de presentar los resultados.

**Estado de pruebas:** la restauración y la ejecución web independiente se comprobaron con éxito; la automatización del pipeline se revisó en cuanto a sintaxis y argumentos, pero no se ejecutó íntegramente como una sola operación. Los resultados pueden variar con cambios de datos, dependencias y hardware.
