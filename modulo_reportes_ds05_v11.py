"""Aviso preventivo tipo recibo; exclusivamente simulación, sin envíos automáticos.

Se conecta al mismo modelo de consumo horario y a las decisiones persistentes de Casos.
Usa solo comparaciones sobre intervalos reales de DS05.
No hay recibos ni ciclos de facturación reales.
"""
from __future__ import annotations

from io import BytesIO
from pathlib import Path
import html
import pandas as pd
import streamlit as st

from modulo_casos_v11 import obtener_decision, CAUSAS_NOTIFICABLES
from correo_api_v11 import enviar_correo_prueba, configuracion_lista, correo_valido

CATEGORIAS = {"T03": "Comercial", "T04": "Industrial", "T05": "Estatal"}
MESES = ["enero", "febrero", "marzo", "abril", "mayo", "junio", "julio", "agosto", "septiembre", "octubre", "noviembre", "diciembre"]


def soles(n):
    return f"S/ {n:,.2f}"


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
      <table style="width:100%;font-size:13px;border-collapse:collapse"><tr><td><b>Distrito:</b> {_texto_html(distrito)}</td><td><b>Medidor:</b> {_texto_html(medidor)}</td></tr><tr style="background:#eef7fc"><td><b>Categoría:</b> {_texto_html(CATEGORIAS.get(tarifa,tarifa))} ({_texto_html(tarifa)})</td><td><b>Fecha de corte observada:</b> {_texto_html(d['corte_texto'])}</td></tr><tr><td><b>Periodo de observación:</b> {_texto_html(d['periodo'])}</td><td><b>Fin del periodo observado:</b> {_texto_html(d['cierre_texto'])}</td></tr></table>
      <div style="background:#0069a4;color:white;font-weight:800;padding:7px;margin-top:12px">DETALLE COMPARATIVO DE CONSUMO Y FACTURACIÓN</div>
      <div style="display:grid;grid-template-columns:1fr 1fr;gap:12px;margin-top:9px">
        <div style="border:1px solid #a9d1e9;padding:10px;min-width:0">
        <div style="font-size:14px;color:#056ca8;font-weight:bold">ESCENARIO ESPERADO</div>
        <p style="font-size:12px">Consumo de referencia (horas medidas)</p>
        <div style="font-weight:bold;font-size:22px">{d['consumo_hasta_corte']:,.2f} m³</div>
        <p style="font-size:12px">Costo de referencia*</p><div style="font-weight:bold;font-size:20px">{t('factura_corte')}</div>
        <div style="font-size:12px;margin-top:10px">Consumo histórico esperado de intervalos: <b>{d['consumo_habitual_mes']:,.2f} m³</b></div>
        <div style="font-size:12px">Costo de referencia <b>estimado</b>: <b>{t('factura_habitual')}</b></div>
        </div>
        <div style="border:1px solid #a9d1e9;padding:10px;min-width:0;background:#fffdf0">
        <div style="font-size:14px;color:#056ca8;font-weight:bold">ESCENARIO REGISTRADO</div>
        <p style="font-size:12px">Consumo observado en mismas horas</p><div style="font-weight:bold;font-size:22px">{d['consumo_proyectado']:,.2f} m³</div>
        <p style="font-size:12px">Costo del consumo observado</p><div style="font-weight:900;font-size:23px;background:#ffe600;padding:5px;color:#bc1d24">{t('factura_proyectada')}</div>
        <div style="font-size:12px;margin-top:9px">Días adicionales modelados: <b>{d['dias_restantes']}</b></div>
        </div>
      </div>
      <div style="display:grid;grid-template-columns:1fr 1fr;gap:12px;font-size:12px;margin-top:9px">
        <div><b>Desglose del escenario esperado:</b><table style="width:100%;border-collapse:collapse">{filas(d['factura_habitual'])}</table></div>
        <div><b>Desglose del consumo registrado:</b><table style="width:100%;border-collapse:collapse">{filas(d['factura_proyectada'])}</table></div>
      </div>
      <div style="background:#ffe600;padding:10px;margin-top:10px;display:flex;justify-content:space-between;gap:10px;align-items:center"><b>IMPACTO ECONÓMICO REFERENCIAL</b><strong style="font-size:23px;color:#aa161e">{soles(d['sobrecosto'])}</strong></div>
      <div style="background:#0069a4;color:white;font-weight:800;padding:7px;margin-top:12px">EVALUACIÓN DEL ESPECIALISTA</div>
      <p style="font-size:12px"><b>Motivo confirmado:</b> {_texto_html(causa)} · <b>Responsable:</b> {_texto_html(responsable)}<br><b>Señales detectadas:</b> {_texto_html(', '.join(etiquetas))}</p>
      <p style="font-size:12px;background:#eaf5fc;padding:10px"><b>Recomendación:</b> revisar y corregir la incidencia según la evaluación del especialista.</p>
      <div style="font-size:10px;border-top:1px solid #a9d1e9;padding-top:8px">*Comparación referencial de los mismos intervalos medidos por DS05. No equivale al consumo mensual íntegro ni a un recibo real. Se estima solo agua potable e IGV, sin saneamiento no confirmado ni cargo fijo. No es documento oficial de SEDAPAL.</div>
    </div>"""


def pdf_aviso(codigo, distrito, medidor, tarifa, d, causa, responsable, etiquetas, mensaje, *, borrador=False):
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
    story=[P('WARMIYAKU','WKTitle'),P('AVISO PREVENTIVO DE CONSUMO INUSUAL','WKCenter'),P('BORRADOR - SIN CONFIRMACIÓN DEL ESPECIALISTA' if borrador else 'SIMULACIÓN - DOCUMENTO NO OFICIAL','WKCenter'),Spacer(1,8)]
    def block(title):
        tb=Table([[P(title,'WKHead')]],colWidths=[182*mm]);tb.setStyle(TableStyle([('BACKGROUND',(0,0),(-1,-1),blue),('LEFTPADDING',(0,0),(-1,-1),8),('TOPPADDING',(0,0),(-1,-1),5),('BOTTOMPADDING',(0,0),(-1,-1),5)]));story.append(tb)
    block('INFORMACIÓN GENERAL')
    info=[[P('Suministro: '+codigo),P('Medidor: '+medidor)],[P('Distrito: '+distrito),P('Tarifa: '+CATEGORIAS.get(tarifa,tarifa)+' ('+tarifa+')')],[P('Fecha de corte observada: '+d['corte_texto']),P('Fin del periodo observado: '+d['cierre_texto'])]]
    tb=Table(info,colWidths=[91*mm,91*mm]);tb.setStyle(TableStyle([('BACKGROUND',(0,1),(-1,1),pale),('BOX',(0,0),(-1,-1),.5,blue),('VALIGN',(0,0),(-1,-1),'TOP'),('TOPPADDING',(0,0),(-1,-1),5),('BOTTOMPADDING',(0,0),(-1,-1),5)]));story.extend([tb,Spacer(1,9)])
    block('COMPARATIVO DE CONSUMO Y FACTURACIÓN')
    comparison=[
      [P('ESCENARIO ESPERADO','WKCenter'),P('ESCENARIO REGISTRADO','WKCenter')],
      [P('Consumo histórico esperado'),P('Consumo registrado en intervalos')],
      [P(f"{d['consumo_hasta_corte']:,.2f} m3",'WKBig'),P(f"{d['consumo_proyectado']:,.2f} m3",'WKBig')],
      [P('Costo referencial esperado*'),P('Costo referencial observado')],
      [P(soles(d['factura_corte']['total']),'WKBig'),P(soles(d['factura_proyectada']['total']),'WKBigR')],
      [P('Costo referencia estimado: '+soles(d['factura_habitual']['total']),'WKSmall'),P('Mismas horas medidas; sin extrapolación','WKSmall')],
    ]
    tb=Table(comparison,colWidths=[91*mm,91*mm]);tb.setStyle(TableStyle([('BACKGROUND',(0,0),(-1,0),pale),('BACKGROUND',(1,4),(1,4),yellow),('BOX',(0,0),(-1,-1),.7,blue),('LINEBEFORE',(1,0),(1,-1),.7,blue),('TOPPADDING',(0,0),(-1,-1),6),('BOTTOMPADDING',(0,0),(-1,-1),6),('VALIGN',(0,0),(-1,-1),'TOP')]));story.extend([tb,Spacer(1,8)])
    block('DETALLE DE COSTOS REFERENCIALES')
    def detail_row(name,key):return [P(name,'WKSmall'),P(soles(d['factura_habitual'][key]),'WKSmall'),P(soles(d['factura_proyectada'][key]),'WKSmall')]
    rows=[[P('Concepto','WKCenter'),P('Patrón esperado','WKCenter'),P('Observado','WKCenter')]]+[detail_row(*v) for v in [('Agua potable','agua'),('Saneamiento','saneamiento'),('Cargo fijo','cargo_fijo'),('IGV 18 %','igv')]]+[[P('TOTAL','WKCenter'),P(soles(d['factura_habitual']['total']),'WKCenter'),P(soles(d['factura_proyectada']['total']),'WKCenter')]]
    tb=Table(rows,colWidths=[72*mm,55*mm,55*mm]);tb.setStyle(TableStyle([('GRID',(0,0),(-1,-1),.4,colors.HexColor('#BCD7E5')),('BACKGROUND',(0,0),(-1,0),pale),('BACKGROUND',(0,-1),(-1,-1),yellow),('TOPPADDING',(0,0),(-1,-1),5),('BOTTOMPADDING',(0,0),(-1,-1),5)]));story.extend([tb,Spacer(1,9)])
    tb=Table([[P('EXCESO ECONÓMICO REFERENCIAL','WKBig'),P(soles(d['sobrecosto']),'WKBigR')]],colWidths=[115*mm,67*mm]);tb.setStyle(TableStyle([('BACKGROUND',(0,0),(-1,-1),yellow),('BOX',(0,0),(-1,-1),.6,blue),('TOPPADDING',(0,0),(-1,-1),9),('BOTTOMPADDING',(0,0),(-1,-1),9)]));story.extend([tb,Spacer(1,9)])
    block('EVALUACIÓN DEL ESPECIALISTA')
    story.extend([P('Estado: '+('PENDIENTE DE CONFIRMACIÓN' if borrador else 'CONFIRMADO')+' | Causa: '+causa+' | Especialista: '+responsable),P('Patrones: '+', '.join(etiquetas),'WKSmall'),Spacer(1,7)])
    block('MENSAJE PREVENTIVO PARA EL CLIENTE')
    story.extend([Spacer(1,5),P(('BORRADOR DE PRUEBA: NO ENVIAR AL CLIENTE. ' if borrador else '')+mensaje,'WKNormal'),Spacer(1,8),P('*Comparación referencial de consumo histórico esperado frente a consumo registrado sobre las mismas horas medidas por DS05. No hay ciclo facturado, recibo anterior real ni estimación de saneamiento. Solo agua e IGV ilustrativos. Documento no oficial; no se enviaron mensajes.','WKSmall')])
    doc.build(story)
    return buf.getvalue()




def _referencia_factura(volumen: float, tarifa: str) -> dict:
    # Un escenario exclusivamente de agua potable + IGV. El tramo T03 queda
    # provisional: se usa el tramo inicial sin suponer el ciclo mensual.
    tasa={'T03':8.82,'T04':9.46,'T05':5.80}[tarifa]
    agua=round(max(0.,volumen)*tasa,2)
    igv=round(agua*.18,2)
    return dict(agua=agua,saneamiento=0.0,cargo_fijo=0.0,igv=igv,total=round(agua+igv,2))


def pantalla_reportes_v10(aud: pd.DataFrame, candidatos:pd.DataFrame, bd: Path, suministro_inicial: str):
    st.markdown('<div class="gu-head">💧 WARMIYAKU | ANÁLISIS DE CONSUMO DE CLIENTES ESPECIALES DE SEDAPAL</div>',unsafe_allow_html=True)
    st.markdown('<div class="gu-board-title">REPORTES · AVISO PREVENTIVO DE CONSUMO</div>',unsafe_allow_html=True)
    opciones=candidatos.suministro.astype(str).tolist()
    if not opciones:
        st.info('No hay candidatos para generar avisos.');return
    codigo=st.selectbox('Suministro',opciones,index=opciones.index(suministro_inicial) if suministro_inicial in opciones else 0)
    fila=aud.set_index('suministro').loc[codigo]
    periodo_fin=str(fila['periodo_fin'])[:10]
    decision=obtener_decision(bd,codigo,periodo_fin)
    autorizado=decision['estado']=='Confirmado' and decision['causa'] in CAUSAS_NOTIFICABLES
    if not autorizado:
        st.info('Para descargar el aviso, primero debe confirmarse la incidencia en Casos. La previsualización es un borrador.')
    esperado=float(fila['consumo_esperado_m3_mismas_horas'])
    observado=float(fila['consumo_actual_m3_intervalos_observados'])
    horas=float(fila['horas_observadas'])
    tarifa=str(fila['cod_tarifa'])
    if not (esperado>0 and observado>=0 and horas>0 and tarifa in CATEGORIAS):
        st.warning('Consumo, cobertura o tarifa insuficientes para generar una comparación económica.');return
    # Dos escenarios para el MISMO conjunto de intervalos observados.
    fact_ref=_referencia_factura(esperado,tarifa)
    fact_obs=_referencia_factura(observado,tarifa)
    inicio=str(fila['periodo_inicio'])[:10]
    corte=pd.Timestamp(periodo_fin)
    d=dict(consumo_hasta_corte=esperado,referencia_hasta_corte=esperado,
           consumo_habitual_mes=esperado,consumo_proyectado=observado,
           consumo_futuro=0,factura_corte=fact_ref,factura_habitual=fact_ref,
           factura_proyectada=fact_obs,
           sobrecosto=max(0,round(fact_obs['total']-fact_ref['total'],2)),
           desviacion=100*(observado/esperado-1),dias_restantes=0,corte_dia=corte.day,
           dias_mes=corte.day,periodo=f'{inicio} a {periodo_fin}',
           corte_texto=corte.strftime('%d/%m/%Y'),cierre_texto=corte.strftime('%d/%m/%Y'))
    st.caption(f'Comparación DS05: {inicio}–{periodo_fin}; {horas:.1f} h de intervalos observados. El costo es referencial, no una factura.')
    etiquetas=['Comparación de consumo en intervalos reales']
    st.markdown(vista_recibo(codigo,str(fila['distrito']),str(fila['id_medidor']),tarifa,d,
                            decision['causa'] if autorizado else 'Pendiente de confirmación',
                            decision['responsable'] if autorizado else 'Sin asignar',etiquetas),unsafe_allow_html=True)
    mensaje=(f'Para el suministro {codigo}, en los intervalos medidos entre {inicio} y {periodo_fin} '
             f'({horas:.1f} horas), el consumo registrado fue {observado:.2f} m³ frente a '
             f'{esperado:.2f} m³ esperados. El costo incremental referencial de agua potable '
             f'e IGV es {soles(d["sobrecosto"])}. '
             'Las cantidades no representan un mes facturado ni prueban por sí mismas una fuga. '
             'Este aviso es informativo, no oficial, y requiere revisión del especialista.')
    mensaje=st.text_area('Mensaje para revisión del especialista',value=mensaje,height=125)
    # Configuración del correo técnico: nunca transmite datos ni PDF del cliente.
    with st.expander("Configurar correo de prueba (API)", expanded=False):
        destinatario = st.text_input("Correo destinatario de prueba", key=f"email_prueba_{codigo}",
                                    placeholder="tu_correo@ejemplo.com")
        hay_api = configuracion_lista()
        if not hay_api:
            st.info("Para habilitar el envío configura WARMIYAKU_SENDGRID_API_KEY y WARMIYAKU_EMAIL_REMITENTE en esta terminal.")
        permiso = st.checkbox("Confirmo que controlo este correo o tengo autorización para usarlo.",
                              key=f"email_permiso_{codigo}")
        st.caption("El correo de prueba solo comprueba la conexión; no incluye datos de suministros ni adjunta el PDF.")

    # Los dos botones son visibles. El PDF borrador es descargable incluso si
    # el caso no se ha confirmado; lleva un aviso prominente NO ENVIAR.
    cols_pdf, cols_mail = st.columns(2, gap="small")
    with cols_pdf:
        if mensaje.strip():
            pdf = pdf_aviso(codigo, str(fila['distrito']), str(fila['id_medidor']), tarifa, d,
                            decision['causa'] if autorizado else 'Por determinar',
                            decision['responsable'] if autorizado else 'Sin asignar',
                            etiquetas, mensaje, borrador=not autorizado)
            st.download_button(
                'Descargar aviso preventivo en PDF' if autorizado else 'Descargar PDF de borrador',
                data=pdf,
                file_name=f"{'aviso' if autorizado else 'BORRADOR_NO_ENVIAR'}_WARMIYAKU_{codigo}_DS05.pdf",
                mime='application/pdf', key=f"pdf_v11_{codigo}", use_container_width=True)
        else:
            st.button('Descargar PDF', disabled=True, key=f"pdf_disabled_v11_{codigo}",use_container_width=True)
    with cols_mail:
        puede = hay_api and correo_valido(destinatario) and permiso
        if st.button('Enviar correo de prueba (API)', disabled=not puede,
                     key=f"email_btn_{codigo}", use_container_width=True):
            try:
                enviar_correo_prueba(destinatario)
            except Exception as exc:
                st.error(f"No se pudo enviar la prueba: {exc}")
            else:
                st.success("El proveedor aceptó el correo de prueba. Revisa bandeja de entrada y spam.")
    if not autorizado:
        st.caption("El PDF es un borrador y NO debe enviarse al cliente. Solo una incidencia confirmada por el especialista habilita el aviso revisado.")
    st.caption("La función de envío real de avisos a clientes permanece deshabilitada.")
