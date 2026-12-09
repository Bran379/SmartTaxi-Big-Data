"""Dashboard de resultados e inferencia SmartTaxi."""
import json
import os
import subprocess
from pathlib import Path

import pandas as pd
import streamlit as st

BASE = Path(__file__).resolve().parents[1]
RESULTADOS = BASE / 'resultados'
PY_SPARK = Path(os.environ.get('SMARTTAXI_SPARK_PYTHON', str(Path(__file__).resolve().parents[1] / '.venv/bin/python')))
HDFS = os.environ.get('SMARTTAXI_HDFS', 'hdfs://localhost:9000/smarttaxi')

st.set_page_config(page_title='SmartTaxi | Big Data', page_icon='🚕', layout='wide')


def tabla(ruta):
    archivo = RESULTADOS / ruta
    if not archivo.is_file():
        st.warning(f'No se encontro {ruta}')
        return pd.DataFrame()
    return pd.read_csv(archivo)


def grafica(nombre, descripcion=None):
    archivo = RESULTADOS / 'graficas' / nombre
    if archivo.is_file():
        st.image(str(archivo), width="stretch")
        if descripcion:
            st.caption(descripcion)
    else:
        st.warning(f'No se encontro {nombre}')


def mostrar_tabla(df):
    if not df.empty:
        st.dataframe(df, width="stretch", hide_index=True)


def predecir(origen, destino, dia, hora):
    if not PY_SPARK.is_file():
        raise RuntimeError(f'No se encontro el entorno de Spark: {PY_SPARK}')
    env = dict(os.environ)
    env.pop('PYTHONPATH', None)
    env.pop('PYTHONHOME', None)
    env['VIRTUAL_ENV'] = str(PY_SPARK.parent.parent)
    env['PATH'] = str(PY_SPARK.parent) + os.pathsep + env.get('PATH', '')
    comando = [str(PY_SPARK), '-u', str(BASE / 'dashboard/predictor.py'),
               '--origen', str(origen), '--destino', str(destino), '--dia', str(dia), '--hora', str(hora)]
    p = subprocess.run(comando, cwd=BASE, env=env, capture_output=True, text=True, timeout=180)
    if p.returncode != 0:
        raise RuntimeError((p.stderr or p.stdout or 'El predictor no devolvio un resultado.')[-4000:])
    for linea in reversed(p.stdout.splitlines()):
        if linea.startswith('SMARTTAXI_JSON='):
            return json.loads(linea.split('=', 1)[1])
    raise RuntimeError('No se encontro el resultado JSON del predictor.')


st.sidebar.title('🚕 SmartTaxi')
st.sidebar.caption('NYC Urban Mobility Analytics')
pagina = st.sidebar.radio('Navegación', ['Inicio', 'Movilidad', 'Calidad de datos', 'Modelos', 'Rendimiento', 'Predictor'])
st.sidebar.divider()
st.sidebar.write('Enero – marzo de 2025')
st.sidebar.caption('Apache Hadoop HDFS · Apache Spark · SparkML')

st.title('🚕 SmartTaxi Big Data')
st.caption('Análisis de movilidad y estimación de la duración de viajes de taxis amarillos de Nueva York.')

if pagina == 'Inicio':
    calidad = tabla('calidad/resumen_calidad.csv')
    prueba = tabla('metrics/evaluacion_final.csv')
    c = st.columns(4)
    if not calidad.empty:
        original = int(calidad['originales'].sum())
        validos = int(calidad['validos'].sum())
        c[0].metric('Viajes originales', f'{original:,}')
        c[1].metric('Viajes procesados', f'{validos:,}')
        c[2].metric('Datos conservados', f'{validos/original:.2%}')
    if not prueba.empty:
        gbt = prueba[(prueba['modelo'] == 'gbt') & (prueba['segmento'] == 'Todos')]
        if not gbt.empty:
            c[3].metric('MAE en marzo', f"{gbt.iloc[0]['mae']:.2f} min")
    st.subheader('Actividad del trimestre')
    grafica('01_viajes_por_mes.png')
    st.subheader('Arquitectura del proyecto')
    st.code('NYC TLC (Parquet + CSV) → Hadoop HDFS → Apache Spark\n→ Limpieza y analítica → SparkML (GBT) → Dashboard', language=None)
    st.info('Los resultados corresponden a viajes registrados en el primer trimestre de 2025; no son datos de tráfico en vivo.')

elif pagina == 'Movilidad':
    st.subheader('Patrones de movilidad observados')
    opciones = {'Viajes por mes': ('01_viajes_por_mes.png', 'viajes_por_mes.csv'),
                'Viajes por hora': ('02_demanda_por_hora.png', 'viajes_por_hora.csv'),
                'Duración por hora': ('03_duracion_por_hora.png', 'viajes_por_hora.csv'),
                'Día de la semana': ('04_viajes_por_dia.png', 'viajes_por_dia.csv'),
                'Distrito de origen': ('05_viajes_por_distrito.png', 'viajes_por_distrito.csv'),
                'Rutas frecuentes': ('06_rutas_frecuentes.png', 'rutas_frecuentes.csv'),
                'Evolución diaria': ('07_evolucion_diaria.png', 'evolucion_diaria.csv')}
    opcion = st.selectbox('Explorar indicador', list(opciones))
    archivo, datos = opciones[opcion]
    grafica(archivo)
    df = tabla('analytics/' + datos)
    mostrar_tabla(df)
    if not df.empty:
        st.download_button('Descargar datos del indicador', df.to_csv(index=False).encode('utf-8'), datos, 'text/csv')
    st.caption('La demanda se aproxima mediante los viajes registrados, no mediante solicitudes de taxi sin atender.')

elif pagina == 'Calidad de datos':
    st.subheader('Limpieza y transformación')
    df = tabla('calidad/resumen_calidad.csv')
    mostrar_tabla(df)
    if not df.empty:
        n, v = int(df['originales'].sum()), int(df['validos'].sum())
        a, b, c = st.columns(3)
        a.metric('Originales', f'{n:,}')
        b.metric('Excluidos', f'{n-v:,}')
        c.metric('Conservados', f'{v/n:.2%}')
        st.bar_chart(df.set_index('periodo')[['validos', 'excluidos']])
        periodo = st.selectbox('Detalle por periodo', df['periodo'].tolist())
        mostrar_tabla(tabla(f'calidad/calidad_{periodo}.csv'))
    st.caption('Los indicadores de pasajeros, distancias e importes atípicos pueden coexistir con registros válidos para el objetivo de duración.')

elif pagina == 'Modelos':
    st.subheader('Comparación de modelos en febrero')
    mostrar_tabla(tabla('metrics/comparacion_modelos.csv'))
    g = st.radio('Métrica de validación', ['MAE', 'RMSE', 'R²'], horizontal=True)
    grafica({'MAE':'08_comparacion_mae.png','RMSE':'09_comparacion_rmse.png','R²':'10_comparacion_r2.png'}[g])
    st.subheader('Evaluación independiente: marzo de 2025')
    df = tabla('metrics/evaluacion_final.csv')
    if not df.empty:
        segmento = st.selectbox('Segmento', ['Todos', 'Con_historial', 'Sin_historial'])
        mostrar_tabla(df[df['segmento'] == segmento])
        st.caption('MAE y RMSE se expresan en minutos. R² no es un porcentaje de aciertos.')
    muestra = RESULTADOS / 'predictions/muestra_marzo.csv'
    if muestra.is_file():
        st.download_button('Descargar muestra de predicciones de marzo', muestra.read_bytes(), 'muestra_marzo.csv', 'text/csv')

elif pagina == 'Rendimiento':
    st.subheader('Escalabilidad local con Spark')
    df = tabla('benchmark/resumen_benchmark.csv')
    mostrar_tabla(df)
    if not df.empty:
        mejor = df.loc[df['tiempo_mediano_s'].idxmin()]
        a, b, c = st.columns(3)
        a.metric('Mejor tiempo', f"{mejor['tiempo_mediano_s']:.3f} s")
        b.metric('Speedup', f"{mejor['speedup']:.4f}×")
        c.metric('Hilos', int(mejor['nucleos']))
    tipo = st.radio('Indicador', ['Tiempo', 'Speedup', 'Eficiencia'], horizontal=True)
    grafica({'Tiempo':'11_benchmark_tiempos.png','Speedup':'12_benchmark_speedup.png','Eficiencia':'13_benchmark_eficiencia.png'}[tipo])
    st.caption('Tres mediciones por configuración, después de un calentamiento. Un único equipo y un DataNode; no es escalabilidad multinodo.')

elif pagina == 'Predictor':
    st.subheader('Estimador de duración de viaje')
    st.write('Selecciona las zonas, el día de la semana y la hora de salida. Se cargará el modelo GBT real desde HDFS, sin reentrenamiento.')
    ruta = BASE / 'data/reference/taxi_zone_lookup.csv'
    if not ruta.is_file():
        st.error('Falta el catálogo local de zonas.')
        st.stop()
    zonas = pd.read_csv(ruta).dropna(subset=['LocationID','Zone','Borough'])
    zonas = zonas[~zonas['LocationID'].isin([264,265])].copy()
    zonas = zonas[~zonas['Zone'].str.strip().str.casefold().isin(['unknown','n/a'])]
    nombres = {int(r.LocationID): f'{r.Zone} — {r.Borough} ({int(r.LocationID)})' for r in zonas.itertuples()}
    ids = sorted(nombres, key=nombres.get)
    dias = {1:'Domingo',2:'Lunes',3:'Martes',4:'Miércoles',5:'Jueves',6:'Viernes',7:'Sábado'}
    with st.form('viaje'):
        a,b = st.columns(2)
        origen = a.selectbox('Zona de origen', ids, index=ids.index(161) if 161 in ids else 0, format_func=nombres.get)
        destino = b.selectbox('Zona de destino', ids, index=ids.index(132) if 132 in ids else 0, format_func=nombres.get)
        dia = a.selectbox('Día de la semana', list(dias), index=5, format_func=dias.get)
        hora = b.selectbox('Hora de salida (Nueva York)', list(range(24)), index=15, format_func=lambda h: f'{h:02d}:00')
        enviar = st.form_submit_button('Estimar duración', type='primary')
    if enviar:
        st.session_state.pop('estimacion', None)
        try:
            with st.spinner('Cargando el modelo y consultando el historial de la ruta en HDFS...'):
                st.session_state['estimacion'] = predecir(origen, destino, dia, hora)
        except subprocess.TimeoutExpired:
            st.error('La consulta superó el límite de ejecución. Comprueba HDFS y la memoria de WSL.')
        except Exception as e:
            st.error('No se pudo completar la predicción. No se generó un valor alternativo.')
            with st.expander('Detalle técnico'):
                st.code(str(e))
    r = st.session_state.get('estimacion')
    if r:
        st.write(f"**{r['origen']} → {r['destino']}** · {dias[r['dia_spark']]} · {r['hora']:02d}:00")
        a,b,c = st.columns(3)
        a.metric('Duración estimada', f"{r['prediccion_min']:.2f} min")
        b.metric('Duración de referencia', f"{r['duracion_hist_min']:.2f} min")
        c.metric('Distancia de referencia', f"{r['distancia_hist_km']:.2f} km")
        if r['ruta_con_historial']:
            st.success(f"Ruta con historial: {r['viajes_hist']:,} viajes de referencia.")
        else:
            st.warning('Ruta sin suficiente historial. Se usaron referencias globales; el error observado en este grupo fue mayor.')
        st.caption('Estimación basada en patrones históricos de 2025. No utiliza tráfico actual, clima ni distancia real del viaje futuro. No es un intervalo de confianza.')
    st.caption(f'Modelo: {HDFS}/models/gbt')
