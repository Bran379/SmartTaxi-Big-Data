# Instalación en Ubuntu Linux

[Volver al inicio](../README.md)

## 1. Requisitos

Ubuntu Linux de 64 bits, Python 3.12 (con soporte para `venv`), OpenJDK 17, Apache Hadoop 3.4.2, conexión a Internet para dependencias y datos, y espacio de disco suficiente. Se recomiendan al menos 8 GiB de RAM y 10 GiB libres para entornos y datos; son valores orientativos, no mínimos certificados. Las versiones de las bibliotecas Python están fijadas en los archivos de dependencias del proyecto.

```bash
sudo apt update
sudo apt install -y git curl openjdk-17-jdk
python3.12 --version
java -version
```

Si Python 3.12 no está disponible en tu instalación de Ubuntu, instala esa versión con un método compatible con tu distribución, incluyendo el módulo `venv`, o utiliza una instalación existente. En Ubuntu 24.04 puede obtenerse con `sudo apt install python3.12 python3.12-venv`. En otras versiones la disponibilidad de paquetes puede variar. No sustituyas el Python del sistema.

## 2. Hadoop

Si Hadoop 3.4.2 ya está instalado y HDFS funciona en `localhost:9000`, conserva su configuración y pasa al apartado 4.

Para una instalación nueva, descarga la distribución binaria 3.4.2 desde [Apache Hadoop Releases](https://hadoop.apache.org/releases.html) o el [archivo oficial](https://archive.apache.org/dist/hadoop/common/hadoop-3.4.2/), verifica el checksum publicado y extrae el archivo. El siguiente ejemplo supone que se ha extraído como `$HOME/hadoop-3.4.2`.

```bash
export JAVA_HOME="$(dirname "$(dirname "$(readlink -f "$(command -v javac)")")")"
export HADOOP_HOME="$HOME/hadoop-3.4.2"
export HADOOP_CONF_DIR="$HADOOP_HOME/etc/hadoop"
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$PATH"
java -version
hadoop version
```

Selecciona Java 17 si tienes varias versiones instaladas. Guarda estas exportaciones en `~/.bashrc` si quieres hacerlas persistentes. Configura `JAVA_HOME` también en `$HADOOP_CONF_DIR/hadoop-env.sh` según tu instalación.

## 3. Configurar un HDFS nuevo de un solo nodo

Solo para una instalación nueva sin datos. Desde la raíz del repositorio:

```bash
cp config/core-site.xml "$HADOOP_CONF_DIR/"
cp config/hdfs-site.xml "$HADOOP_CONF_DIR/"
```

Las plantillas utilizan el directorio personal del usuario y replicación 1. Verifica las rutas antes de continuar. **Nunca formatees un NameNode que ya contenga datos.** El comando de formateo es únicamente para inicializar por primera vez un HDFS vacío:

```bash
hdfs namenode -format
```

Inicia los servicios con tu usuario normal:

```bash
hdfs --daemon start namenode
hdfs --daemon start datanode
jps
hdfs dfsadmin -safemode wait
hdfs dfsadmin -report
hdfs dfs -ls /
```

Debe existir un DataNode activo y el modo seguro debe estar desactivado. No expongas este HDFS de demostración a una red pública. Más información: [Hadoop Single Node Setup](https://hadoop.apache.org/docs/r3.4.2/hadoop-project-dist/hadoop-common/SingleCluster.html).

## 4. Instalar las dependencias del proyecto

Clona o descarga el repositorio y entra a su raíz (preferentemente en un directorio sin espacios). Ejecuta:

```bash
bash scripts/00_instalar_dependencias.sh
```

Si tu Python 3.12 utiliza una ruta distinta:

```bash
PYTHON_BIN=/ruta/a/python3.12 bash scripts/00_instalar_dependencias.sh
```

El instalador crea `.venv` para procesamiento y `.venv-ui` para Streamlit. No necesita otro proyecto de Python. PySpark puede tardar al construir su paquete.

```bash
.venv/bin/python -m pip check
.venv-ui/bin/python -m pip check
.venv/bin/python -c 'import pyspark; print(pyspark.__version__)'
.venv-ui/bin/python -c 'import streamlit; print(streamlit.__version__)'
```

Las versiones comprobadas durante el desarrollo fueron Python 3.12.16, Spark 3.5.8, Streamlit 1.68.0, OpenJDK 17 y Hadoop 3.4.2. La instalación desde cero de Hadoop mediante estas plantillas no se ha probado en otra computadora.

Continúa con el [manual de ejecución](manual_ejecucion.md).
