"""Consumos DS05 reales: intervalos finales, nunca lecturas horarias inventadas."""
from __future__ import annotations
import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from fuentes_ds05_v10 import intervalos_suministro, referencia_rolling

MESES = {8:'Agosto',9:'Septiembre',10:'Octubre'}


def pantalla_consumos_v10(aud:pd.DataFrame, suministro_inicial:str):
    st.markdown('<div class="gu-head">💧 WARMIYAKU | ANÁLISIS DE CONSUMO DE CLIENTES ESPECIALES DE SEDAPAL</div>',unsafe_allow_html=True)
    st.markdown('<div class="gu-board-title">DETALLE DE CONSUMOS POR SUMINISTRO</div>',unsafe_allow_html=True)
    opciones=sorted(aud.suministro.astype(str).tolist(),key=lambda s:int(s.split('_')[-1]) if s.split('_')[-1].isdigit() else 999999)
    selected=st.selectbox('Seleccionar suministro',opciones,index=opciones.index(suministro_inicial) if suministro_inicial in opciones else 0)
    dato=aud.set_index('suministro').loc[selected]
    st.caption(f"Distrito: {dato['distrito']} · Medidor: {dato['id_medidor']} · Categoría: {dato['cod_tarifa']} · DS05: agosto–octubre 2026")
    vista=st.radio('Agrupación', ['Por día','Por mes'],horizontal=True)
    with st.spinner('Consultando intervalos reales de DS05…'):
        x=intervalos_suministro(selected,'DS05V10')
    x=x.loc[x.elegible].copy()
    if x.empty:
        st.warning('No se dispone de intervalos elegibles para este suministro. No equivale a consumo cero.')
        return
    if vista=='Por día':
        fecha_fin=x.fecha_lectura.max().normalize()
        fecha_ini=fecha_fin-pd.Timedelta(days=29)
        x=x.loc[(x.fecha_anterior>=fecha_ini) & (x.fecha_lectura<=fecha_fin+pd.Timedelta(days=1))]
        x['grupo']=x.fecha_lectura.dt.normalize()
        cortes=sorted(x.grupo.unique())
        etiqueta=lambda t:pd.Timestamp(t).strftime('%d/%m')
    else:
        x['grupo']=x.fecha_lectura.dt.to_period('M').dt.to_timestamp()
        cortes=sorted(x.grupo.unique())
        etiqueta=lambda t:pd.Timestamp(t).strftime('%m/%Y')
    if x.empty:
        st.info('No hay intervalos elegibles en este periodo.')
        return
    # Importante: agregamos intervalos según FIN de lectura, no declaramos
    # consumo calendario puro. El estimado usa historia ANTERIOR al grupo.
    all_x=intervalos_suministro(selected,'DS05V10')
    resultados=[]
    for grupo in cortes:
        grupo=pd.Timestamp(grupo)
        a=x.loc[x.grupo==grupo]
        h=float(a.horas_intervalo.sum())
        observado=float(a.diferencia_m3.sum())
        tasa=referencia_rolling(all_x,grupo)
        esperado=(tasa*h) if tasa is not None else None
        resultados.append({'Periodo':etiqueta(grupo),'Observado':observado,'Esperado':esperado,
                           'Horas':h,'Intervalos':len(a)})
    d=pd.DataFrame(resultados)
    fig=go.Figure()
    fig.add_trace(go.Bar(x=d.Periodo,y=d.Observado,name='Consumo registrado',marker_color='#7350BF'))
    fig.add_trace(go.Scatter(x=d.Periodo,y=d.Esperado,name='Patrón histórico esperado',mode='lines+markers',
                             line=dict(color='#21A0D0',width=2.5),connectgaps=False))
    fig.update_layout(height=350,margin=dict(l=5,r=5,t=20,b=12),paper_bgcolor='white',plot_bgcolor='white',
                      legend=dict(orientation='h',y=1.15,x=0),yaxis_title='Volumen de intervalos (m³)',
                      hovermode='x unified',font=dict(family='Arial',color='#4B446B'))
    st.plotly_chart(fig,use_container_width=True,config={'displayModeBar':False})
    st.caption('Cada volumen corresponde a diferencias de lecturas reales agrupadas por fecha de FINALIZACIÓN del intervalo; algunos intervalos cruzan medianoche. No equivale necesariamente al consumo íntegro de cada día o mes. Las referencias usan hasta 28 días anteriores, con cobertura mínima; los vacíos no se rellenan.')
    a,b,c=st.columns(3)
    a.metric('Volumen registrado (intervalos mostrados)',f"{d.Observado.sum():,.2f} m³")
    b.metric('Horas medidas',f"{d.Horas.sum():,.1f} h")
    c.metric('Grupos con referencia',f"{d.Esperado.notna().sum()}/{len(d)}")
    with st.expander('Detalle de cobertura y comparación'):
        st.dataframe(d.rename(columns={'Periodo':'Periodo de finalización','Observado':'Registrado (m³)',
                  'Esperado':'Esperado (m³)','Horas':'Horas medidas','Intervalos':'Intervalos'}),hide_index=True,use_container_width=True)
    st.caption('Un aumento nocturno, un vacío de lecturas o una variación elevada NO confirman por sí solos una fuga. Solo el especialista determina su causa.')
