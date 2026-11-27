"""WARMIYAKU V10: solamente fuentes DS05/DS06 y resultados V9; ninguna simulación de 2025."""
from __future__ import annotations
from pathlib import Path
import pandas as pd
import streamlit as st

BASE = Path(__file__).resolve().parent
AUDITORIA = BASE/'DATOS'/'validacion'/'ipw_v9_consolidado'/'auditoria_1453_suministros.csv'
TABLA = BASE/'DATOS'/'validacion'/'ipw_v9_consolidado'/'tabla_tablero_7_columnas_EXPERIMENTAL.csv'
PARQUET = BASE/'DATOS'/'procesados'/'ds05_ds06_t03_t04_t05'

@st.cache_data(show_spinner=False)
def auditoria_v9(sello: float) -> pd.DataFrame:
    df=pd.read_csv(AUDITORIA, dtype={'suministro':'string','cod_tarifa':'string','id_medidor':'string'}, encoding='utf-8-sig')
    if df['suministro'].duplicated().any() or len(df)!=1453:
        raise ValueError('La auditoría V9 no tiene los 1453 suministros únicos esperados.')
    if not df.cod_tarifa.dropna().isin(['T03','T04','T05']).all():
        raise ValueError('Categorías inválidas en la auditoría V9.')
    return df

@st.cache_data(show_spinner=False)
def candidatos_v9(sello: float) -> pd.DataFrame:
    d=pd.read_csv(TABLA,encoding='utf-8-sig')
    d=d.rename(columns={'Prioridad':'prioridad','Suministro':'suministro', 'Distrito':'distrito',
                        'Consumo actual':'consumo_m3','Consumo esperado':'consumo_esperado_m3','Variación':'variacion_texto'})
    for k in ['consumo_m3','consumo_esperado_m3']:
        d[k]=pd.to_numeric(d[k],errors='coerce')
    d['variacion_pct']=100*(d['consumo_m3']/d['consumo_esperado_m3']-1)
    d['prioridad']=d['prioridad'].astype(str)
    if d.suministro.duplicated().any() or not d.prioridad.isin(['Alta','Media','Baja']).all():
        raise ValueError('Candidatos V9 duplicados o con prioridad inválida.')
    return d

@st.cache_resource(show_spinner=False)
def spark_ds05():
    from pyspark.sql import SparkSession
    s=(SparkSession.builder.master('local[*]').appName('WARMIYAKU_V10_DS05')
       .config('spark.sql.session.timeZone','America/Lima')
       .config('spark.sql.shuffle.partitions','8')
       .config('spark.ui.showConsoleProgress','false').getOrCreate())
    s.sparkContext.setLogLevel('ERROR')
    return s

@st.cache_data(show_spinner=False,ttl=900,max_entries=128)
def intervalos_suministro(suministro: str, versiones: str) -> pd.DataFrame:
    from pyspark.sql import functions as F
    if not PARQUET.is_dir():
        raise FileNotFoundError(f'Falta el Parquet procesado: {PARQUET}')
    sp=spark_ds05()
    x=(sp.read.parquet(str(PARQUET))
       .filter(F.col('suministro')==suministro)
       .select('fecha_anterior','fecha_lectura','horas_intervalo','diferencia_m3','estado_intervalo')
       .toPandas())
    for k in ('fecha_anterior','fecha_lectura'):
        x[k]=pd.to_datetime(x[k],errors='coerce')
    for k in ('horas_intervalo','diferencia_m3'):
        x[k]=pd.to_numeric(x[k],errors='coerce')
    x=x.sort_values('fecha_lectura').reset_index(drop=True)
    x['elegible']=x['estado_intervalo'].isin(['VALIDO','INTERVALO_PROLONGADO']) & x.horas_intervalo.gt(0) & x.horas_intervalo.le(9) & x.diferencia_m3.ge(0)
    return x


def referencia_rolling(x: pd.DataFrame, instante, dias=28):
    """Tasa solo de intervalos previos que finalizan antes del instante.
    No reconstruye consumo por hora, no extrapola horas faltantes.
    """
    t=pd.Timestamp(instante)
    hist=x.loc[x.elegible & (x.fecha_anterior>=t-pd.Timedelta(days=dias)) & (x.fecha_lectura<t)]
    if hist.empty or hist.horas_intervalo.sum()<120 or hist.fecha_lectura.dt.normalize().nunique()<14:
        return None
    h=float(hist.horas_intervalo.sum())
    return float(hist.diferencia_m3.sum())/h if h else None
