import os
import sys
import socket
from datetime import datetime
from pyspark.sql import SparkSession

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

spark = (
    SparkSession.builder
    .appName("SmartTaxi_Verificacion")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

print("\nSMARTTAXI BIG DATA")
print("VERIFICACION DEL ENTORNO\n")
print("Equipo:", socket.gethostname())
print("Fecha:", datetime.now())
print("Python:", sys.version.split()[0])
print("Spark:", spark.version)
print("Modo:", spark.sparkContext.master)
print("Memoria:", spark.conf.get("spark.driver.memory"))

datos = spark.createDataFrame(
    [(1, 15.0), (2, 22.0), (3, 10.0)],
    ["id_viaje", "duracion_min"]
)

datos.show()

print("Registros procesados:", datos.count())
print("Estado: Spark funciona correctamente")

spark.stop()
