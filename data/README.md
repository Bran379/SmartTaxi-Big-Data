# Datos del proyecto

Fuente: [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).

- `raw/`: tres archivos Yellow Taxi de enero a marzo de 2025, descargables mediante `bash scripts/01_descargar_datos.sh` desde la raíz. No se incluyen en Git.
- `reference/`: catálogo `taxi_zone_lookup.csv`.
- `hdfs_snapshot/analytics/`: referencias históricas por ruta y globales en formato Parquet.
- `hdfs_snapshot/processed/modelado/validacion/`: conjunto de validación para reproducir la verificación del predictor.

Los modelos exportados están en `modelos/` y los resultados en `resultados/`. No se incluyen los datasets procesados completos ni todas las predicciones de marzo. Consulta las condiciones de uso y atribución de la fuente antes de redistribuir los datos y las muestras.
