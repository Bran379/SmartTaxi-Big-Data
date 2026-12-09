# Arquitectura de SmartTaxi

```mermaid
flowchart TD
 A[Datos originales NYC TLC] --> B[HDFS: raw y reference]
 B --> C[Spark SQL: limpieza y transformación]
 C --> D[HDFS: processed/viajes]
 D --> E[Análisis exploratorio y benchmark]
 D --> F[Referencias y conjuntos temporales]
 F --> G[Spark MLlib: lineal, RF y GBT]
 G --> H[HDFS: models]
 G --> I[Evaluación de marzo]
 E --> J[CSV y PNG locales]
 I --> J
 F --> K[HDFS: analytics/referencia_rutas y referencia_global]
 H --> L[Predictor Python: GBT]
 K --> L
 L --> M[Dashboard Streamlit]
 J --> M
```

HDFS funciona en modo de un solo nodo. Spark ejecuta tareas en paralelo en modo local. La aplicación visualiza los resultados locales y carga el modelo y referencias desde HDFS para cada solicitud de predicción.
