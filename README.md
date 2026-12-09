# 🚕 SmartTaxi Big Data

**Análisis de movilidad urbana y estimación de la duración de viajes de taxis amarillos de Nueva York.**

![Python](https://img.shields.io/badge/Python-3.12-3776AB) ![Hadoop](https://img.shields.io/badge/Hadoop-3.4.2-E5AB24) ![Spark](https://img.shields.io/badge/Spark-3.5.8-E25A1C) ![Streamlit](https://img.shields.io/badge/Streamlit-1.68.0-FF4B4B) ![Ubuntu](https://img.shields.io/badge/Ubuntu-Linux-E95420)

Proyecto académico de Ingeniería en Inteligencia Artificial, IPN – UPIIT. Integra Hadoop HDFS, Apache Spark, Spark MLlib y Streamlit para estudiar los patrones de movilidad y estimar cuánto puede durar un viaje a partir del origen, destino, día y hora de salida.

## Resultados principales

| Indicador | Resultado |
|---|---:|
| Viajes originales | 11,198,026 |
| Viajes válidos | 10,972,338 |
| Registros conservados | 97.98 % |
| Viajes evaluados en marzo | 4,052,066 |
| MAE final del modelo GBT | 4.0324 min |
| RMSE final | 6.6784 min |
| R² final | 0.6963 |
| Predicciones con error absoluto de hasta 5 min | 76.02 % |
| Aceleración de la consulta con 4 hilos | 2.06× |

## Objetivo

Procesar datos reales de movilidad a gran escala, identificar patrones de demanda y comparar métodos de predicción de duración. La aplicación permite consultar los resultados y realizar estimaciones con el modelo entrenado, sin repetir el entrenamiento.

## Arquitectura

```mermaid
flowchart TD
    A[NYC TLC: archivos Parquet y catálogo de zonas] --> B[Hadoop HDFS: datos originales]
    B --> C[Apache Spark: limpieza y transformación]
    C --> D[HDFS: datos procesados]
    D --> E[Análisis exploratorio y rendimiento]
    D --> F[Spark MLlib: entrenamiento y evaluación]
    E --> G[CSV y gráficas]
    F --> G
    F --> H[HDFS: modelos y referencias históricas]
    G --> I[Streamlit: SmartTaxi]
    H --> I
```

## Datos y metodología

Fuente: [NYC Taxi & Limousine Commission – Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). Se utilizaron los archivos Yellow Taxi de enero, febrero y marzo de 2025 y el catálogo de zonas.

| Mes | Viajes originales | Viajes válidos |
|---|---:|---:|
| Enero | 3,475,226 | 3,407,475 |
| Febrero | 3,577,543 | 3,512,797 |
| Marzo | 4,145,257 | 4,052,066 |
| Total | 11,198,026 | 10,972,338 |

![Viajes por mes](resultados/graficas/01_viajes_por_mes.png)

La referencia histórica se construyó con viajes del 1 al 7 de enero (609,035 registros). Las rutas con al menos 20 viajes cuentan con una referencia propia; las demás utilizan referencias globales. El entrenamiento utilizó una muestra de 139,368 viajes de enero 8–31; la validación, 70,370 viajes de febrero; la prueba final utilizó los 4,052,066 viajes válidos de marzo sin reentrenar. El modelo emplea 11 variables temporales, geográficas y de historial, sin utilizar información real del viaje futuro.

## Análisis de movilidad

La mayor demanda por hora se observó a las 18:00 (828,770 viajes); Manhattan fue el distrito de origen predominante. Se analizaron horarios, días, distritos, zonas y rutas frecuentes.

![Demanda por hora](resultados/graficas/02_demanda_por_hora.png)

Consulta las [13 gráficas](resultados/graficas/) y los [resultados analíticos](resultados/analytics/).

## Comparación de modelos

Resultados de validación de febrero. MAE y RMSE se expresan en minutos.

| Método | MAE | RMSE | R² |
|---|---:|---:|---:|
| Promedio global | 7.8002 | 11.2775 | -0.0004 |
| Promedio por ruta | 4.4655 | 7.8350 | 0.5171 |
| Regresión lineal | 4.1715 | 6.6796 | 0.6491 |
| Random Forest | 3.9860 | 6.3584 | 0.6820 |
| **Gradient Boosted Trees (GBT)** | **3.8234** | **6.1840** | **0.6992** |

![Comparación MAE](resultados/graficas/08_comparacion_mae.png)

GBT fue seleccionado por su menor error de validación. En marzo alcanzó un MAE de 4.0324 min; para rutas con historial fue de 3.3544 min y para rutas sin suficiente historial, de 9.0588 min. Consulta las [métricas originales](resultados/metrics/).

## Rendimiento del procesamiento

Se ejecutó la misma consulta sobre 10,972,338 registros, con 24 particiones de lectura y tres repeticiones medidas por configuración después de un calentamiento. Los resultados fueron equivalentes en las tres configuraciones.

| Hilos Spark local | Tiempo mediano (s) | Speedup | Eficiencia |
|---:|---:|---:|---:|
| 1 | 5.3861 | 1.0000 | 100.00 % |
| 2 | 3.1659 | 1.7013 | 85.06 % |
| 4 | 2.6160 | 2.0589 | 51.47 % |

![Tiempos de procesamiento](resultados/graficas/11_benchmark_tiempos.png)

La consulta redujo su tiempo mediano aproximadamente 51.43 % con cuatro hilos. No representa una aceleración del pipeline completo ni una prueba de escalabilidad entre varias computadoras.

## Aplicación SmartTaxi

El dashboard incluye seis apartados: Inicio, Movilidad, Calidad de datos, Modelos, Rendimiento y Predictor. Las estimaciones cargan el PipelineModel GBT y sus referencias desde HDFS.

Ejemplos comprobados (domingo, 15:00, hora de Nueva York):

| Origen → destino | Estimación | Referencia |
|---|---:|---|
| East Chelsea → Midtown Center | 14.80 min | 622 viajes históricos |
| Seaport → Midtown North | 20.15 min | Referencias globales |

## Instalación y ejecución en Ubuntu Linux

- [Manual de instalación](docs/manual_instalacion.md): Python 3.12, Java 17, Hadoop 3.4.2 y dependencias.
- [Manual de ejecución](docs/manual_ejecucion.md): demostración rápida y reproducción completa.

Con Hadoop configurado, iniciado y accesible desde la terminal, ejecutar desde la raíz del repositorio:

```bash
bash scripts/00_instalar_dependencias.sh
export HADOOP_CONF_DIR="${HADOOP_CONF_DIR:-$HADOOP_HOME/etc/hadoop}"
export SPARK_LOCAL_DIRS="$HOME/smarttaxi_tmp"
mkdir -p "$SPARK_LOCAL_DIRS"
export SMARTTAXI_HDFS=hdfs://localhost:9000/smarttaxi_demo
bash scripts/09_restaurar_demo.sh
.venv/bin/python -u dashboard/predictor.py --verificar
bash scripts/10_iniciar_dashboard.sh
```

Abrir http://localhost:8501. Utilizar una ruta HDFS nueva para la demostración; si el puerto está ocupado, definir `SMARTTAXI_PORT=8502` antes de iniciar.

Para reproducir los experimentos desde un HDFS donde `/smarttaxi` no exista, consultar el manual y ejecutar `bash scripts/11_ejecutar_pipeline.sh`. No borrar ni formatear almacenamiento existente para ejecutar el proyecto.

## Organización

```text
SmartTaxi_Big_Data/
├── .streamlit/   Configuración visual
├── config/       Plantillas de Hadoop
├── dashboard/    Aplicación y predictor
├── data/         Catálogo y snapshot para demostración
├── docs/         Manuales, arquitectura y evidencias
├── modelos/      Tres modelos entrenados exportados
├── resultados/   Métricas, tablas, gráficas y muestras
├── scripts/      Procesamiento y automatización
├── .gitignore
├── README.md
└── requirements.txt
```

Los registros de ejecución se conservan localmente; pueden publicarse después de una revisión de privacidad. Los archivos Parquet originales de gran volumen se descargan desde la fuente oficial. Los entornos virtuales no forman parte del repositorio.

## Verificación y limitaciones

- Se verificó la integridad del HDFS original: 123 archivos, 100 bloques validados, ningún bloque perdido o corrupto.
- Se instalaron entornos Python independientes y se comprobó la restauración del modelo GBT, sus referencias y las predicciones en dos casos; las 11 variables coincidieron sin diferencia.
- Se comprobó la aplicación restaurada desde el navegador. Los 15 programas Python y seis scripts Bash pasaron la revisión de sintaxis.
- El script automatizado de ejecución completa se revisó estáticamente; aún no se ha ejecutado de extremo a extremo como una sola operación.
- HDFS se ejecutó con un nodo y replicación de 1. Spark empleó paralelismo local, no un clúster multinodo.
- Las estimaciones se basan en datos históricos de 2025. No consideran tráfico actual, clima ni distancia real de un viaje futuro. No son intervalos de confianza.
- La fuente puede revisar los archivos publicados; una nueva descarga o ejecución en otro equipo puede producir diferencias. El benchmark original verifica la cantidad esperada de registros de este experimento.

## Referencias

- [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
- [Apache Hadoop 3.4.2 – configuración de un nodo](https://hadoop.apache.org/docs/r3.4.2/hadoop-project-dist/hadoop-common/SingleCluster.html)
- [Apache Spark](https://spark.apache.org/docs/)
- [Streamlit](https://docs.streamlit.io/)

Proyecto académico – Ingeniería en Inteligencia Artificial, IPN – UPIIT. Los datos proceden de NYC TLC; se conserva la atribución a su fuente.
