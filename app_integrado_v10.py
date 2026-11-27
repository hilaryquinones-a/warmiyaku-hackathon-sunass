"""WARMIYAKU V10: cuatro módulos conectados a DS05 y V9 (PRUEBA AISLADA).
No sustituir app.py. No cambiar datos históricos ni usar DS07 como evidencia.
"""
from __future__ import annotations
import html
import os
import sys
import sqlite3
from pathlib import Path
from urllib.parse import quote

os.environ.setdefault('PYSPARK_PYTHON',sys.executable)
os.environ.setdefault('PYSPARK_DRIVER_PYTHON',sys.executable)

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from fuentes_ds05_v10 import BASE,AUDITORIA,TABLA,auditoria_v9,candidatos_v9,intervalos_suministro,referencia_rolling
from modulo_consumos_ds05_v10 import pantalla_consumos_v10
from modulo_casos_v9_formulario import pantalla_casos,preparar_bd_prueba
from modulo_reportes_ds05_v10 import pantalla_reportes_v10

st.set_page_config(page_title='WARMIYAKU | Clientes especiales de SEDAPAL',page_icon='💧',layout='wide',initial_sidebar_state='expanded')
st.markdown(f'<style>{(BASE/"estilos.css").read_text(encoding="utf-8")}</style>',unsafe_allow_html=True)

BD_PRUEBA=BASE/'decisiones_warmiyaku_V10_PRUEBA.sqlite3'
BD_ORIGINAL=BASE/'decisiones_warmiyaku.sqlite3'
preparar_bd_prueba(BD_ORIGINAL,BD_PRUEBA)

try:
    if not AUDITORIA.exists() or not TABLA.exists():
        raise FileNotFoundError('Faltan resultados V9. Ejecuta primero consolidar_ipw_v9.py, sin reemplazar tu proyecto.')
    aud=auditoria_v9(AUDITORIA.stat().st_mtime_ns)
    casos=candidatos_v9(TABLA.stat().st_mtime_ns)
except Exception as exc:
    st.error('No se encontraron los datos consolidados V9: '+str(exc))
    st.stop()

vista=st.query_params.get('vista','tablero')
if vista not in ['tablero','consumos','casos','reportes']:vista='tablero'
seleccion_param=st.query_params.get('suministro','Suministro_1152')
periodo_fin=str(aud.iloc[0].periodo_fin)[:10]

with st.sidebar:
    st.markdown(f'''<div class="gu-side-brand"><b>💧 WARMIYAKU</b><span>Clientes especiales · Sedapal</span></div>
<div class="gu-side-sep"></div><div class="gu-nav">
<div class="{'active' if vista=='tablero' else ''}"><a href="?vista=tablero" style="color:inherit;text-decoration:none;display:block">▣ &nbsp;Tablero</a></div>
<div class="{'active' if vista=='casos' else ''}"><a href="?vista=casos" style="color:inherit;text-decoration:none;display:block">▤ &nbsp;Casos</a></div>
<div class="{'active' if vista=='consumos' else ''}"><a href="?vista=consumos" style="color:inherit;text-decoration:none;display:block">◷ &nbsp;Consumos</a></div>
<div class="{'active' if vista=='reportes' else ''}"><a href="?vista=reportes" style="color:inherit;text-decoration:none;display:block">▥ &nbsp;Reportes</a></div>
</div><div class="gu-side-sep"></div><div class="gu-nav"><div>⚙️ &nbsp;Configuración</div></div>
<div class="gu-side-foot">DS05 + DS06 · IPW experimental V9 · agosto–octubre 2026</div>''',unsafe_allow_html=True)

if vista=='casos':
    pantalla_casos(casos,periodo_fin,BD_PRUEBA,seleccion_param)
elif vista=='consumos':
    pantalla_consumos_v10(aud,seleccion_param)
elif vista=='reportes':
    pantalla_reportes_v10(aud,casos,BD_PRUEBA,seleccion_param)
else:
    st.markdown('<div class="gu-head">💧 WARMIYAKU | ANÁLISIS DE CONSUMO DE CLIENTES ESPECIALES DE SEDAPAL</div>',unsafe_allow_html=True)
    st.markdown('<div class="gu-board-title">TABLERO DE CASOS DE CONSUMO INUSUAL</div>',unsafe_allow_html=True)
    conteo=casos.prioridad.value_counts().to_dict()
    tarjetas=[('Casos priorizados',len(casos),'blue'),('Prioridad alta',conteo.get('Alta',0),'green'),
              ('Prioridad media',conteo.get('Media',0),'blue'),('Prioridad baja',conteo.get('Baja',0),'green')]
    st.markdown('<div class="gu-cards">'+''.join(f'<div class="gu-card gu-card-{color}"><div class="gu-card-label">{txt}</div><div class="gu-card-val">{val}</div></div>' for txt,val,color in tarjetas)+'</div>',unsafe_allow_html=True)
    st.markdown('<div class="gu-section">Consumo por periodo</div><div class="gu-section-spacer" aria-hidden="true"></div>',unsafe_allow_html=True)
    cizq,cder=st.columns([3.55,1.0],gap='small')
    ficha=aud.set_index('suministro')
    # Catálogo completo de 1453 suministros reales. No DS01 ni SUM-000116.
    suministros=sorted(ficha.index.astype(str).tolist(),key=lambda s:int(s.split('_')[-1]) if s.split('_')[-1].isdigit() else 999999)
    if seleccion_param not in suministros:seleccion_param='Suministro_1152' if 'Suministro_1152' in suministros else suministros[0]
    with cizq:
        seleccionado=st.selectbox('Suministro',suministros,index=suministros.index(seleccion_param),key='tablero_supply')
        if st.query_params.get('suministro')!=seleccionado:
            st.query_params['suministro']=seleccionado
        try:
            x=intervalos_suministro(seleccionado,'DS05V10')
            x=x.loc[x.elegible].copy()
            # Sólo los días del período seleccionado y sus intervalos enteramente contenidos.
            ini=pd.Timestamp('2026-10-24');fin=pd.Timestamp('2026-10-31')
            actual=x.loc[(x.fecha_anterior>=ini)&(x.fecha_lectura<fin)].copy()
            actual['fecha_fin']=actual.fecha_lectura.dt.normalize()
            d=actual.groupby('fecha_fin',as_index=False).agg(observado=('diferencia_m3','sum'),horas=('horas_intervalo','sum'))
            base=ficha.loc[seleccionado]
            tasa=(float(base.consumo_esperado_m3_mismas_horas)/float(base.horas_observadas)
                  if pd.notna(base.consumo_esperado_m3_mismas_horas) and pd.notna(base.horas_observadas) and float(base.horas_observadas)>0 else None)
            if tasa is not None and tasa>0:
                d['esperado']=d.horas*tasa
            else:
                d['esperado']=float('nan')
            dias=pd.date_range(ini,fin-pd.Timedelta(days=1),freq='D')
            d=d.set_index('fecha_fin').reindex(dias)
            fig=go.Figure()
            fig.add_trace(go.Scatter(x=d.index.strftime('%d/%m'),y=d.observado,mode='lines+markers',name='Consumo registrado',
                                     line=dict(color='#7350BF',width=3.2),connectgaps=False))
            fig.add_trace(go.Scatter(x=d.index.strftime('%d/%m'),y=d.esperado,mode='lines',name='Patrón histórico esperado',
                                     line=dict(color='#B7A6CF',width=2.1,dash='dash'),connectgaps=False))
            fig.update_layout(height=265,margin=dict(l=6,r=8,t=9,b=5),paper_bgcolor='white',plot_bgcolor='white',
                              font=dict(family='Arial',size=12,color='#4B446B'),hovermode='x unified',
                              legend=dict(orientation='h',x=0,y=1.18,xanchor='left',yanchor='top'),
                              yaxis_title='Intervalos (m³)',yaxis=dict(rangemode='tozero'))
            st.plotly_chart(fig,use_container_width=True,config={'displayModeBar':False})
        except Exception as exc:
            st.warning('No se pudo construir la curva de intervalos: '+str(exc))
        st.caption('24–30 oct 2026 · Volumen de intervalos agrupados por fecha de finalización, no reconstrucción horaria ni consumo diario completo.')
    with cder:
        r=ficha.loc[seleccionado]
        st.markdown(f'<div class="gu-supply"><h4>Suministro seleccionado</h4><p><b>{html.escape(seleccionado)}</b></p><p>{html.escape(str(r.distrito))}</p><p>Medidor: {html.escape(str(r.id_medidor))}</p><p>Tarifa: {html.escape(str(r.cod_tarifa))}</p></div>',unsafe_allow_html=True)
        def _p(campo):
            try:
                v=float(r[campo])
                return f"{v:.1f}/100" if pd.notna(v) else "N/D"
            except (TypeError,ValueError,KeyError):
                return "N/D"
        valor_ipw=_p('ipw_experimental')
        st.markdown(f"""<div class="gu-vars"><h4>Variables consideradas · IPW</h4>
<div><span>▤</span> Impacto económico (30 %) · {_p('E')}</div>
<div><span>◇</span> Volumen excedente (25 %) · {_p('V')}</div>
<div><span>◷</span> Persistencia (20 %) · {_p('P')}</div>
<div><span>↗</span> Desviación (20 %) · {_p('D')}</div>
<div><span>◆</span> Categoría T05 (5 %) · {_p('C')}</div>
<div><b>IPW experimental: {valor_ipw}</b></div></div>""",unsafe_allow_html=True)
    st.markdown('<div class="gu-section">Casos a revisar por prioridad</div>',unsafe_allow_html=True)
    st.caption('IPW V9 experimental · 24–30 oct 2026 · volúmenes sobre las mismas horas medidas. Ninguna prioridad confirma una fuga.')
    filas=[]
    for caso in casos.itertuples(index=False):
        nivel=str(caso.prioridad).lower()
        enlace='?vista=casos&suministro='+quote(str(caso.suministro),safe='')
        filas.append('<tr>'
           f'<td><span class="gu-pill gu-pill-{nivel}">{html.escape(str(caso.prioridad))}</span></td>'
           f'<td><strong>{html.escape(str(caso.suministro))}</strong></td>'
           f'<td>{html.escape(str(caso.distrito))}</td>'
           f'<td>{caso.consumo_m3:,.2f} m³</td>'
           f'<td>{caso.consumo_esperado_m3:,.2f} m³</td>'
           f'<td><span class="gu-v-{nivel}">{caso.variacion_pct:+,.1f} %</span></td>'
           f'<td><a class="gu-action" href="{enlace}" target="_self">Revisar</a></td></tr>')
    st.markdown('<div class="gu-table-wrap"><table class="gu-table">'
          '<colgroup><col style="width:12%"><col style="width:17%"><col style="width:20%">'
          '<col style="width:14%"><col style="width:14%"><col style="width:12%"><col style="width:11%"></colgroup>'
          '<thead><tr><th>Prioridad</th><th>Suministro</th><th>Distrito</th><th>Consumo actual</th>'
          '<th>Consumo esperado</th><th>Variación</th><th>Acción</th></tr></thead><tbody>'
          +''.join(filas)+'</tbody></table></div>',unsafe_allow_html=True)
