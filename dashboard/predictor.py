"""Inferencia de SmartTaxi con el PipelineModel guardado en HDFS."""
import argparse
import csv
import json
import math
import os
import sys
from pathlib import Path

BASE = Path(__file__).resolve().parents[1]
HDFS = os.environ.get('SMARTTAXI_HDFS', 'hdfs://localhost:9000/smarttaxi').rstrip('/')
VARIABLES = ['hora_sin', 'hora_cos', 'dia_sin', 'dia_cos', 'fin_semana',
             'misma_zona', 'mismo_distrito', 'duracion_hist_min',
             'distancia_hist_km', 'log_viajes_hist', 'ruta_con_historial']


def cargar_zonas():
    with (BASE / 'data/reference/taxi_zone_lookup.csv').open(encoding='utf-8-sig', newline='') as f:
        return {int(r['LocationID']): r for r in csv.DictReader(f)
                if r.get('LocationID') and r.get('Zone') and r.get('Borough')}


def iniciar():
    os.environ['PYSPARK_PYTHON'] = sys.executable
    os.environ.setdefault('SPARK_LOCAL_IP', '127.0.0.1')
    os.environ.setdefault('SPARK_LOCAL_DIRS', str(Path.home() / 'smarttaxi_tmp'))
    Path(os.environ['SPARK_LOCAL_DIRS']).mkdir(parents=True, exist_ok=True)
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.appName('SmartTaxi_Predictor').master('local[2]')
             .config('spark.driver.memory', '1g')
             .config('spark.sql.shuffle.partitions', '8')
             .config('spark.sql.session.timeZone', 'America/New_York')
             .config('spark.ui.showConsoleProgress', 'false').getOrCreate())
    spark.sparkContext.setLogLevel('ERROR')
    return spark


def valor_global(fila, candidatos):
    for nombre in candidatos:
        if nombre in fila and fila[nombre] is not None:
            return float(fila[nombre])
    raise RuntimeError(f'No se encontro {candidatos} en referencia_global. Columnas: {list(fila)}')


class Predictor:
    def __init__(self, spark):
        from pyspark.ml import PipelineModel
        from pyspark.ml.feature import VectorAssembler
        self.spark = spark
        self.zonas = cargar_zonas()
        self.modelo = PipelineModel.load(f'{HDFS}/models/gbt')
        ensambladores = [s for s in self.modelo.stages if isinstance(s, VectorAssembler)]
        if len(ensambladores) != 1 or list(ensambladores[0].getInputCols()) != VARIABLES:
            raise RuntimeError('Las variables del PipelineModel no coinciden con el predictor. No se realizara una prediccion.')
        self.rutas = spark.read.parquet(f'{HDFS}/analytics/referencia_rutas')
        globales = spark.read.parquet(f'{HDFS}/analytics/referencia_global').take(2)
        if len(globales) != 1:
            raise RuntimeError('Se esperaba exactamente una fila de referencia global.')
        g = globales[0].asDict()
        self.duracion_global = valor_global(g, ['duracion_global', 'duracion_global_min', 'duracion_hist_min', 'duracion_promedio', 'duracion_promedio_min'])
        self.distancia_global = valor_global(g, ['distancia_global', 'distancia_global_km', 'distancia_hist_km', 'distancia_promedio', 'distancia_promedio_km'])
        self.referencia_columnas = list(g)

    def variables(self, origen, destino, dia, hora):
        from pyspark.sql import functions as F
        if not (1 <= dia <= 7 and 0 <= hora <= 23):
            raise ValueError('Dia u hora fuera de rango.')
        if origen not in self.zonas or destino not in self.zonas:
            raise ValueError('Zona fuera del catalogo.')
        filas = self.rutas.where((F.col('origen_id') == origen) & (F.col('destino_id') == destino)).take(2)
        if len(filas) > 1:
            raise RuntimeError('La referencia contiene mas de una fila para la ruta.')
        r = filas[0].asDict() if filas else {}
        n = int(r.get('ruta_viajes') or 0)
        if filas and n < 20:
            raise RuntimeError('La referencia contiene una ruta con menos de 20 viajes.')
        con_historial = int(bool(filas))
        duracion = r.get('duracion_hist_min')
        distancia = r.get('distancia_hist_km')
        duracion = self.duracion_global if duracion is None else float(duracion)
        distancia = self.distancia_global if distancia is None else float(distancia)
        ah = hora * 2 * math.pi / 24
        ad = (dia - 1) * 2 * math.pi / 7
        datos = dict(zip(VARIABLES, [math.sin(ah), math.cos(ah), math.sin(ad), math.cos(ad),
                                    float(dia in (1, 7)), float(origen == destino),
                                    float(self.zonas[origen]['Borough'] == self.zonas[destino]['Borough']),
                                    duracion, distancia, math.log1p(n), float(con_historial)]))
        return datos, n

    def predecir(self, origen, destino, dia, hora):
        datos, n = self.variables(origen, destino, dia, hora)
        fila = self.spark.createDataFrame([tuple(float(datos[k]) for k in VARIABLES)], VARIABLES)
        valor = float(self.modelo.transform(fila).select('prediction').first()[0])
        if not math.isfinite(valor) or valor < 0:
            raise RuntimeError('El modelo devolvio una duracion no valida.')
        return {'prediccion_min': valor, 'duracion_hist_min': datos['duracion_hist_min'],
                'distancia_hist_km': datos['distancia_hist_km'], 'viajes_hist': n,
                'ruta_con_historial': bool(datos['ruta_con_historial']),
                'origen': self.zonas[origen]['Zone'], 'destino': self.zonas[destino]['Zone'],
                'dia_spark': dia, 'hora': hora}

    def verificar(self):
        from pyspark.sql import functions as F
        validacion = self.spark.read.parquet(f'{HDFS}/processed/modelado/validacion')
        pruebas = []
        for segmento in (1, 0):
            fila = validacion.where(F.col('ruta_con_historial') == segmento).select('origen_id', 'destino_id', *VARIABLES).first()
            if fila is None:
                raise RuntimeError(f'No hay una fila de validacion para segmento {segmento}.')
            r = fila.asDict()
            hora = round(math.atan2(r['hora_sin'], r['hora_cos']) * 24 / (2 * math.pi)) % 24
            dia = round(math.atan2(r['dia_sin'], r['dia_cos']) * 7 / (2 * math.pi)) % 7 + 1
            origen, destino = int(r['origen_id']), int(r['destino_id'])
            datos, _ = self.variables(origen, destino, dia, hora)
            errores = {k: abs(float(r[k]) - float(datos[k])) for k in VARIABLES}
            diferentes = {k: v for k, v in errores.items() if v > 1e-6}
            if diferentes:
                raise RuntimeError(f'Variables distintas para segmento {segmento}: {diferentes}')
            original = self.spark.createDataFrame([tuple(float(r[k]) for k in VARIABLES)], VARIABLES)
            esperado = float(self.modelo.transform(original).select('prediction').first()[0])
            calculado = self.predecir(origen, destino, dia, hora)['prediccion_min']
            if abs(esperado - calculado) > 1e-6:
                raise RuntimeError('La prediccion no coincide con la de la fila de validacion.')
            pruebas.append({'segmento': 'Con historial' if segmento else 'Sin historial',
                            'origen_id': origen, 'destino_id': destino, 'dia': dia, 'hora': hora,
                            'diferencia_maxima_variables': max(errores.values()),
                            'prediccion_original': esperado, 'prediccion_interfaz': calculado})
        return {'estado': 'Verificacion correcta', 'variables': VARIABLES,
                'columnas_referencia_global': self.referencia_columnas, 'pruebas': pruebas}


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--verificar', action='store_true')
    p.add_argument('--origen', type=int)
    p.add_argument('--destino', type=int)
    p.add_argument('--dia', type=int)
    p.add_argument('--hora', type=int)
    a = p.parse_args()
    if not a.verificar and None in (a.origen, a.destino, a.dia, a.hora):
        p.error('Indica origen, destino, dia y hora, o usa --verificar.')
    spark = iniciar()
    try:
        predictor = Predictor(spark)
        if a.verificar:
            resultado = predictor.verificar()
            print('SMARTTAXI BIG DATA\nVERIFICACION DEL PREDICTOR')
            print('Modelo: GBT almacenado en HDFS')
            print('Variables verificadas:', len(VARIABLES))
            for prueba in resultado['pruebas']:
                print('\nSegmento:', prueba['segmento'])
                print('Prediccion original:', prueba['prediccion_original'])
                print('Prediccion interfaz:', prueba['prediccion_interfaz'])
                print('Diferencia maxima de variables:', prueba['diferencia_maxima_variables'])
            print('\nEstado:', resultado['estado'])
        else:
            resultado = predictor.predecir(a.origen, a.destino, a.dia, a.hora)
        print('SMARTTAXI_JSON=' + json.dumps(resultado, ensure_ascii=True))
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
