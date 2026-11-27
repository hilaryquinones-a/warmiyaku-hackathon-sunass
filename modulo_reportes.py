"""Aviso preventivo tipo recibo; exclusivamente simulación, sin envíos automáticos.

Se conecta al mismo modelo de consumo horario y a las decisiones persistentes de Casos.
La fecha de corte y el cierre son supuestos de la demostración hasta que SEDAPAL
entregue los ciclos reales. La facturación anterior REAL no está disponible.
"""
from __future__ import annotations

from datetime import datetime
from io import BytesIO
from pathlib import Path
import calendar
import html
import pandas as pd
import streamlit as st
from modulo_consumos import detalle_horario, describir_patrones
from modulo_casos import obtener_decision, CAUSAS_NOTIFICABLES
from tarifas import factura_estimada

CATEGORIAS = {"T03": "Comercial", "T04": "Industrial", "T05": "Estatal"}
MESES = ["enero", "febrero", "marzo", "abril", "mayo", "junio", "julio", "agosto", "septiembre", "octubre", "noviembre", "diciembre"]


def soles(n):
    return f"S/ {n:,.2f}"


def datos_escenarios(pdf: pd.DataFrame, corte_dia: int, tarifa: str, anio: int, mes: int):
    """Escenario de continuidad: usar perfil observado reciente por hora / día semana.

    No predice una causa ni un recibo real. Para cada hora futura usa la media
    observada de ese mismo día de semana y hora dentro de días recientes; si
    falta utiliza la media de todas las horas equivalentes del tramo observado.
    """
    data = pdf.copy()
    data["fecha_hora"] = pd.to_datetime(data["fecha_hora"])
    limite = pd.Timestamp(year=anio,month=mes,day=corte_dia,hour=23)
    observados = data[(data.fecha_hora <= limite) & data.consumo_m3.notna()].copy()
    restantes = data[data.fecha_hora > limite].copy()
    dias = calendar.monthrange(anio, mes)[1]
    horas_requeridas = corte_dia*24
    if len(observados) != horas_requeridas or observados["fecha_hora"].nunique() != horas_requeridas:
        raise ValueError("El tramo hasta el corte debe contener 24 lecturas por día, sin duplicados ni faltantes")
    if len(data) != dias*24 or data["fecha_hora"].nunique() != dias*24:
        raise ValueError("Para esta demostración se necesita un mes calendario completo en la base")
    if data.esperado_m3.isna().any():
        raise ValueError("No hay una referencia histórica completa para el periodo")
    obs_acum = float(observados.consumo_m3.sum())
    esp_acum = float(data[data.fecha_hora <= limite].esperado_m3.sum())
    esp_total = float(data.esperado_m3.sum())
    observados["hora"] = observados.fecha_hora.dt.hour
    observados["dia_semana"] = observados.fecha_hora.dt.dayofweek
    recientes = observados[observados.fecha_hora > limite-pd.Timedelta(days=7)]
    media_hora = recientes.groupby("hora")["consumo_m3"].mean().to_dict()
    media_dia_hora = recientes.groupby(["dia_semana","hora"])["consumo_m3"].mean().to_dict()
    restantes["hora"] = restantes.fecha_hora.dt.hour
    restantes["dia_semana"] = restantes.fecha_hora.dt.dayofweek
    proy_rest = sum(float(media_dia_hora.get((int(r.dia_semana),int(r.hora)), media_hora.get(int(r.hora), 0.0))) for r in restantes.itertuples())
    proyectado = obs_acum + proy_rest
    # Facturación de volumen parcial: cifra orientativa, no monto exigible a esa fecha.
    fact_acum = factura_estimada(tarifa, obs_acum)
    fact_base = factura_estimada(tarifa, esp_total)
    fact_proy = factura_estimada(tarifa, proyectado)
    return {
        "consumo_hasta_corte":obs_acum, "referencia_hasta_corte":esp_acum,
        "consumo_habitual_mes":esp_total, "consumo_proyectado":proyectado,
        "consumo_futuro":proy_rest, "factura_corte": fact_acum,
        "factura_habitual":fact_base, "factura_proyectada":fact_proy,
        "sobrecosto": round(fact_proy["total"]-fact_base["total"],2),
        "desviacion": (obs_acum/esp_acum-1)*100 if esp_acum>0 else None,
        "dias_restantes":dias-corte_dia, "corte_dia":corte_dia, "dias_mes": dias,
        "periodo":f"{anio}-{mes:02d}",
        "corte_texto": f"{corte_dia:02d}/{mes:02d}/{anio}",
        "cierre_texto":f"{dias:02d}/{mes:02d}/{anio}",
    }


def frase_causa_confirmada(causa: str) -> str:
    """Convierte las etiquetas internas de Casos en frases naturales para el aviso."""
    equivalencias = {
        "Fuga confirmada": "la existencia de una fuga",
        "Incremento injustificado confirmado": "un incremento injustificado del consumo",
    }
    return equivalencias.get(causa, "una anomalía en el consumo")


def _texto_html(valor):
    return html.escape(str(valor))


def vista_recibo(codigo, distrito, medidor, tarifa, d, causa, responsable, etiquetas):
    """Solo HTML estático para la previsualización; sin elementos interactivos."""
    t=lambda k: soles(d[k]["total"])
    diferencia = d["consumo_proyectado"]-d["consumo_habitual_mes"]
    filas=lambda f: "".join(
        f'<tr><td>{etiqueta}</td><td style="text-align:right">{soles(f[campo])}</td></tr>'
        for etiqueta,campo in [("Agua potable", "agua"),("Saneamiento", "saneamiento"),("Cargo fijo", "cargo_fijo"),("IGV (18 %)", "igv")]
    )
    return f"""
    <div style="background:white;border:2px solid #0785c6;color:#142d44;font-family:Arial,sans-serif;padding:18px;margin:6px 0;border-radius:3px">
      <div style="display:flex;justify-content:space-between;align-items:start;gap:12px;border-bottom:3px solid #0785c6;padding-bottom:12px">
       <div><div style="font-weight:900;color:#007dbd;font-size:27px">💧 WARMIYAKU</div><div style="font-size:12px">Clientes especiales · SEDAPAL</div><div style="font-size:11px;margin-top:3px">SIMULACIÓN · NO ES RECIBO OFICIAL</div></div>
       <div style="text-align:right"><div style="background:#ffe600;padding:10px 15px;color:#073b6c;font-weight:800">Suministro<br>{_texto_html(codigo)}</div><div style="font-size:12px;margin-top:8px">AVISO PREVENTIVO</div></div>
      </div>
      <div style="background:#0069a4;color:white;font-weight:800;padding:7px;margin-top:12px">INFORMACIÓN GENERAL</div>
      <table style="width:100%;font-size:13px;border-collapse:collapse"><tr><td><b>Distrito:</b> {_texto_html(distrito)}</td><td><b>Medidor:</b> {_texto_html(medidor)}</td></tr><tr style="background:#eef7fc"><td><b>Categoría:</b> {_texto_html(CATEGORIAS.get(tarifa,tarifa))} ({_texto_html(tarifa)})</td><td><b>Corte de análisis (simulado):</b> {_texto_html(d['corte_texto'])}</td></tr><tr><td><b>Periodo simulado:</b> {_texto_html(d['periodo'])}</td><td><b>Fin del mes simulado:</b> {_texto_html(d['cierre_texto'])}</td></tr></table>
      <div style="background:#0069a4;color:white;font-weight:800;padding:7px;margin-top:12px">DETALLE COMPARATIVO DE CONSUMO Y FACTURACIÓN</div>
      <div style="display:grid;grid-template-columns:1fr 1fr;gap:12px;margin-top:9px">
        <div style="border:1px solid #a9d1e9;padding:10px;min-width:0">
        <div style="font-size:14px;color:#056ca8;font-weight:bold">LO QUE ESTÁ PASANDO</div>
        <p style="font-size:12px">Consumo acumulado hasta el corte</p>
        <div style="font-weight:bold;font-size:22px">{d['consumo_hasta_corte']:,.2f} m³</div>
        <p style="font-size:12px">Importe equivalente de ese volumen*</p><div style="font-weight:bold;font-size:20px">{t('factura_corte')}</div>
        <div style="font-size:12px;margin-top:10px">Consumo histórico esperado del mes: <b>{d['consumo_habitual_mes']:,.2f} m³</b></div>
        <div style="font-size:12px">Factura histórica <b>estimada</b>: <b>{t('factura_habitual')}</b></div>
        </div>
        <div style="border:1px solid #a9d1e9;padding:10px;min-width:0;background:#fffdf0">
        <div style="font-size:14px;color:#056ca8;font-weight:bold">SI CONTINÚA HASTA EL CIERRE</div>
        <p style="font-size:12px">Consumo total proyectado al cierre</p><div style="font-weight:bold;font-size:22px">{d['consumo_proyectado']:,.2f} m³</div>
        <p style="font-size:12px">Factura estimada al cierre</p><div style="font-weight:900;font-size:23px;background:#ffe600;padding:5px;color:#bc1d24">{t('factura_proyectada')}</div>
        <div style="font-size:12px;margin-top:9px">Días restantes: <b>{d['dias_restantes']}</b></div>
        </div>
      </div>
      <div style="display:grid;grid-template-columns:1fr 1fr;gap:12px;font-size:12px;margin-top:9px">
        <div><b>Desglose del escenario de referencia:</b><table style="width:100%;border-collapse:collapse">{filas(d['factura_habitual'])}</table></div>
        <div><b>Desglose de la proyección:</b><table style="width:100%;border-collapse:collapse">{filas(d['factura_proyectada'])}</table></div>
      </div>
      <div style="background:#ffe600;padding:10px;margin-top:10px;display:flex;justify-content:space-between;gap:10px;align-items:center"><b>IMPACTO ECONÓMICO ESTIMADO</b><strong style="font-size:23px;color:#aa161e">{soles(d['sobrecosto'])}</strong></div>
      <div style="background:#0069a4;color:white;font-weight:800;padding:7px;margin-top:12px">EVALUACIÓN DEL ESPECIALISTA</div>
      <p style="font-size:12px"><b>Motivo confirmado:</b> {_texto_html(causa)} · <b>Responsable:</b> {_texto_html(responsable)}<br><b>Señales detectadas:</b> {_texto_html(', '.join(etiquetas))}</p>
      <p style="font-size:12px;background:#eaf5fc;padding:10px"><b>Recomendación:</b> revisar y corregir la incidencia antes del cierre del ciclo de facturación para contener el posible incremento del importe.</p>
      <div style="font-size:10px;border-top:1px solid #a9d1e9;padding-top:8px">*El importe acumulado es orientativo, no una deuda exigible. El corte y el cierre son fechas de un mes calendario simulado, NO fechas de un ciclo real ni de vencimiento. La referencia histórica es una estimación, NO una factura anterior pagada. La proyección puede variar. Documento informativo, no recibo ni cobranza oficial de SEDAPAL.</div>
    </div>"""


def pdf_aviso(codigo, distrito, medidor, tarifa, d, causa, responsable, etiquetas, mensaje):
    """PDF de una página, estilo factura, con tabla y disclaimer prominente."""
    from reportlab.platypus import SimpleDocTemplate, Paragraph, Table, TableStyle, Spacer, KeepTogether
    from reportlab.lib import colors
    from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
    from reportlab.lib.enums import TA_CENTER, TA_RIGHT
    from reportlab.lib.pagesizes import A4
    from reportlab.lib.units import mm
    buf=BytesIO()
    doc=SimpleDocTemplate(buf,pagesize=A4,rightMargin=13*mm,leftMargin=13*mm,topMargin=12*mm,bottomMargin=12*mm)
    blue=colors.HexColor('#007DB9'); navy=colors.HexColor('#123B65'); pale=colors.HexColor('#EAF5FC');yellow=colors.HexColor('#FFF000')
    sty=getSampleStyleSheet()
    sty.add(ParagraphStyle(name='WKTitle',parent=sty['Heading1'],fontName='Helvetica-Bold',fontSize=20,leading=23,textColor=blue,spaceAfter=5))
    sty.add(ParagraphStyle(name='WKHead',fontName='Helvetica-Bold',fontSize=10.5,leading=13,textColor=colors.white))
    sty.add(ParagraphStyle(name='WKNormal',fontName='Helvetica',fontSize=9,leading=13,textColor=navy))
    sty.add(ParagraphStyle(name='WKSmall',fontName='Helvetica',fontSize=7.3,leading=10,textColor=navy))
    sty.add(ParagraphStyle(name='WKBig',fontName='Helvetica-Bold',fontSize=15,leading=18,textColor=navy))
    sty.add(ParagraphStyle(name='WKBigR',fontName='Helvetica-Bold',fontSize=16,leading=19,textColor=colors.HexColor('#B51E24')))
    sty.add(ParagraphStyle(name='WKCenter',fontName='Helvetica-Bold',fontSize=10,leading=13,alignment=TA_CENTER,textColor=navy))
    P=lambda s,style='WKNormal':Paragraph(html.escape(str(s)).replace('\n','<br/>'),sty[style])
    story=[P('WARMIYAKU','WKTitle'),P('AVISO PREVENTIVO DE CONSUMO INUSUAL','WKCenter'),P('SIMULACIÓN - DOCUMENTO NO OFICIAL','WKCenter'),Spacer(1,8)]
    def block(title):
        tb=Table([[P(title,'WKHead')]],colWidths=[182*mm]);tb.setStyle(TableStyle([('BACKGROUND',(0,0),(-1,-1),blue),('LEFTPADDING',(0,0),(-1,-1),8),('TOPPADDING',(0,0),(-1,-1),5),('BOTTOMPADDING',(0,0),(-1,-1),5)]));story.append(tb)
    block('INFORMACIÓN GENERAL')
    info=[[P('Suministro: '+codigo),P('Medidor: '+medidor)],[P('Distrito: '+distrito),P('Tarifa: '+CATEGORIAS.get(tarifa,tarifa)+' ('+tarifa+')')],[P('Corte de análisis (simulado): '+d['corte_texto']),P('Fin del mes simulado: '+d['cierre_texto'])]]
    tb=Table(info,colWidths=[91*mm,91*mm]);tb.setStyle(TableStyle([('BACKGROUND',(0,1),(-1,1),pale),('BOX',(0,0),(-1,-1),.5,blue),('VALIGN',(0,0),(-1,-1),'TOP'),('TOPPADDING',(0,0),(-1,-1),5),('BOTTOMPADDING',(0,0),(-1,-1),5)]));story.extend([tb,Spacer(1,9)])
    block('COMPARATIVO DE CONSUMO Y FACTURACIÓN')
    comparison=[
      [P('LO QUE ESTÁ PASANDO','WKCenter'),P('SI CONTINÚA HASTA EL CIERRE','WKCenter')],
      [P('Consumo acumulado a corte'),P('Consumo proyectado al cierre')],
      [P(f"{d['consumo_hasta_corte']:,.2f} m3",'WKBig'),P(f"{d['consumo_proyectado']:,.2f} m3",'WKBig')],
      [P('Importe equivalente del volumen acumulado*'),P('Facturación estimada al cierre')],
      [P(soles(d['factura_corte']['total']),'WKBig'),P(soles(d['factura_proyectada']['total']),'WKBigR')],
      [P('Referencia histórica mensual estimada: '+soles(d['factura_habitual']['total']),'WKSmall'),P('Restan '+str(d['dias_restantes'])+' días del mes simulado','WKSmall')],
    ]
    tb=Table(comparison,colWidths=[91*mm,91*mm]);tb.setStyle(TableStyle([('BACKGROUND',(0,0),(-1,0),pale),('BACKGROUND',(1,4),(1,4),yellow),('BOX',(0,0),(-1,-1),.7,blue),('LINEBEFORE',(1,0),(1,-1),.7,blue),('TOPPADDING',(0,0),(-1,-1),6),('BOTTOMPADDING',(0,0),(-1,-1),6),('VALIGN',(0,0),(-1,-1),'TOP')]));story.extend([tb,Spacer(1,8)])
    block('DETALLE DE FACTURACIÓN ESTIMADA')
    def detail_row(name,key):return [P(name,'WKSmall'),P(soles(d['factura_habitual'][key]),'WKSmall'),P(soles(d['factura_proyectada'][key]),'WKSmall')]
    rows=[[P('Concepto','WKCenter'),P('Histórico estimado','WKCenter'),P('Al cierre','WKCenter')]]+[detail_row(*v) for v in [('Agua potable','agua'),('Saneamiento','saneamiento'),('Cargo fijo','cargo_fijo'),('IGV 18 %','igv')]]+[[P('TOTAL','WKCenter'),P(soles(d['factura_habitual']['total']),'WKCenter'),P(soles(d['factura_proyectada']['total']),'WKCenter')]]
    tb=Table(rows,colWidths=[72*mm,55*mm,55*mm]);tb.setStyle(TableStyle([('GRID',(0,0),(-1,-1),.4,colors.HexColor('#BCD7E5')),('BACKGROUND',(0,0),(-1,0),pale),('BACKGROUND',(0,-1),(-1,-1),yellow),('TOPPADDING',(0,0),(-1,-1),5),('BOTTOMPADDING',(0,0),(-1,-1),5)]));story.extend([tb,Spacer(1,9)])
    tb=Table([[P('SOBRECOSTO POTENCIAL','WKBig'),P(soles(d['sobrecosto']),'WKBigR')]],colWidths=[115*mm,67*mm]);tb.setStyle(TableStyle([('BACKGROUND',(0,0),(-1,-1),yellow),('BOX',(0,0),(-1,-1),.6,blue),('TOPPADDING',(0,0),(-1,-1),9),('BOTTOMPADDING',(0,0),(-1,-1),9)]));story.extend([tb,Spacer(1,9)])
    block('EVALUACIÓN DEL ESPECIALISTA')
    story.extend([P('Estado: CONFIRMADO | Causa: '+causa+' | Especialista: '+responsable),P('Patrones: '+', '.join(etiquetas),'WKSmall'),Spacer(1,7)])
    block('MENSAJE PREVENTIVO PARA EL CLIENTE')
    story.extend([Spacer(1,5),P(mensaje,'WKNormal'),Spacer(1,8),P('*Importe parcial orientativo, no exigible. Fecha de corte y fin del mes: periodo calendario SIMULADO, no ciclo real ni vencimiento. La referencia histórica es ESTIMADA, no recibo anterior real. La proyección puede variar. Documento informativo, no recibo ni cobranza oficial de SEDAPAL. No se ha enviado ningún mensaje.','WKSmall')])
    doc.build(story)
    return buf.getvalue()


def pantalla_reportes(spark, ruta_horaria, tipo_lectura, anio_base, ficha, bd_decisiones: Path, suministro_inicial: str):
    st.markdown('<div class="gu-head">💧 WARMIYAKU | ANÁLISIS DE CONSUMO DE CLIENTES ESPECIALES DE SEDAPAL</div>', unsafe_allow_html=True)
    st.markdown('<div class="gu-board-title">REPORTES · AVISO PREVENTIVO DE CONSUMO</div>',unsafe_allow_html=True)
    st.caption('Modelo visual inspirado en la comparación de escenarios elegida. Generación y descarga manual por el especialista. Sin envíos automáticos.')
    if not ruta_horaria:
        st.warning('Esta demostración de Reportes necesita la fuente horaria simulada.')
        return
    codigos=ficha.index.tolist()
    if not codigos:
        st.warning('No existen suministros disponibles.')
        return
    elegido=st.selectbox('Suministro',codigos,index=codigos.index(suministro_inicial) if suministro_inicial in codigos else 0,key='reportes_suministro')
    uno, dos, tres = st.columns([1,1,1])
    with uno:anio=st.selectbox('Año', [2026,2025], key='reportes_anio')
    with dos:mes=st.selectbox('Mes',list(range(1,13)),index=7,format_func=lambda n:MESES[n-1].capitalize(),key='reportes_mes')
    with tres:
        dias=calendar.monthrange(anio,mes)[1]
        corte=st.number_input('Día de corte simulado',min_value=7,max_value=max(7,dias-1),value=min(15,dias-1),step=1)
    periodo=f'{anio}-{mes:02d}-01'
    decision=obtener_decision(bd_decisiones,elegido,periodo)
    st.write('**Estado en Casos:**',decision['estado'],'· **Causa:**',decision['causa'])
    habilitado = decision['estado']=='Confirmado' and decision['causa'] in CAUSAS_NOTIFICABLES
    if not habilitado:
        st.warning('El aviso no se puede emitir: primero el especialista debe confirmar una fuga o incremento injustificado en Casos, para este suministro y periodo.')
        st.markdown(f'[Ir a Casos](?vista=casos&suministro={elegido})')
        st.info('Para la demostración, la vista previa estará marcada como BORRADOR NO AUTORIZADO. El botón de descarga estará desactivado.')
    version=Path(ruta_horaria)
    try:
        pdf=detalle_horario(spark,str(version),tipo_lectura,anio_base,elegido,anio,mes,f'{version.stat().st_mtime_ns}:{version.stat().st_size}')
        if pdf.empty:
            st.info('No hay lecturas para ese periodo.');return
        d=datos_escenarios(pdf,int(corte),str(ficha.loc[elegido]['tarifa']),anio,mes)
    except (ValueError,FileNotFoundError) as exc:
        st.warning(f'No se pudo generar una comparación fiable: {exc}')
        return
    etiquetas,_=describir_patrones(pdf,anio,anio_base)
    dato=ficha.loc[elegido]
    st.warning('Demostración: la fecha de corte y el fin de mes son fechas de análisis SIMULADAS, no fechas reales de facturación ni de vencimiento. No tenemos el recibo anterior: la referencia económica es estimada, no un pago real. El importe acumulado no es exigible y la proyección al cierre puede variar.')
    st.markdown(vista_recibo(elegido,str(dato['distrito']),str(dato['medidor']),str(dato['tarifa']),d,decision['causa'],decision['responsable'],etiquetas),unsafe_allow_html=True)
    st.markdown('#### Mensaje sugerido al cliente')
    recomendado=(f'Estimado responsable del suministro {elegido}: tras la evaluación del especialista, '
       f'se ha confirmado {frase_causa_confirmada(decision["causa"])}. Hasta el corte de análisis simulado del {d["corte_texto"]}, '
       f'el consumo acumulado es de {d["consumo_hasta_corte"]:,.2f} m³. '
       f'Si el patrón actual continuara hasta el fin del mes simulado ({d["cierre_texto"]}), '
       f'el consumo podría alcanzar {d["consumo_proyectado"]:,.2f} m³, con una facturación '
       f'estimada de {soles(d["factura_proyectada"]["total"])} frente a '
       f'{soles(d["factura_habitual"]["total"])} del escenario histórico estimado. '
       f'La diferencia potencial sería {soles(d["sobrecosto"])}. '
       'Se recomienda verificar y corregir oportunamente la incidencia. '
       'El corte y el cierre no son fechas reales del ciclo de facturación; la referencia histórica no es un recibo anterior real. Este aviso es preventivo, no equivale a un recibo oficial.')
    mensaje=st.text_area('Texto editable por el especialista',value=recomendado,height=180,key=f'mensaje_reporte_v2_{elegido}_{periodo}_{corte}')
    if habilitado:
        if not mensaje.strip():
            st.error('El mensaje no puede estar vacío.')
        else:
            contenido=pdf_aviso(elegido,str(dato['distrito']),str(dato['medidor']),str(dato['tarifa']),d,decision['causa'],decision['responsable'],etiquetas,mensaje)
            st.download_button('Descargar aviso preventivo en PDF',data=contenido,file_name=f'aviso_WARMIYAKU_{elegido}_{anio}_{mes:02d}.pdf',mime='application/pdf',type='primary')
            st.caption('La descarga no envía un mensaje. El especialista deberá revisar el PDF y realizar el envío manualmente por el canal institucional autorizado.')
    else:
        st.button('Descargar aviso preventivo en PDF',disabled=True)
