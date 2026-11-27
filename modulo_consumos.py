"""Vista detallada de suministros para WARMIYACU.

Calcula en PySpark una referencia horaria de 2025 por suministro,
mes, día de semana y hora; no diagnostica fugas ni simula recibos oficiales.
"""
from __future__ import annotations

from datetime import date
import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from pyspark.sql import functions as F
from tarifas import factura_estimada


def _sol(valor: float) -> str:
    return f"S/ {valor:,.2f}"


@st.cache_data(show_spinner=False, ttl=3600, max_entries=48)
def detalle_horario(_spark, ruta: str, tipo_lectura: str, anio_base: int,
                    suministro: str, anio: int, mes: int, version_fuente: str) -> pd.DataFrame:
    from datos_horarios import leer_horario
    df = leer_horario(_spark, ruta, tipo_lectura).filter(F.col("suministro") == suministro)
    x = (df.withColumn("mes", F.month("fecha_hora"))
         .withColumn("dia_semana", F.dayofweek("fecha_hora"))
         .withColumn("hora", F.hour("fecha_hora")))
    patron = (x.filter((F.year("fecha_hora") == anio_base) & (F.col("mes") == mes))
              .groupBy("mes", "dia_semana", "hora")
              .agg(F.avg("consumo_m3").alias("esperado_m3")))
    elegido = x.filter((F.year("fecha_hora") == anio) & (F.col("mes") == mes))
    pdf = (elegido.join(F.broadcast(patron), ["mes", "dia_semana", "hora"], "left")
           .select("fecha_hora", "consumo_m3", "esperado_m3")
           .orderBy("fecha_hora").toPandas())
    pdf["fecha_hora"] = pd.to_datetime(pdf["fecha_hora"])
    return pdf



# Reglas iniciales EXPLÍCITAS para describir patrones; no diagnostican causas.
# Se podrán calibrar con anomalías verificadas por el ESCE.
UMBRAL_HORA = 0.20                 # Hora >= 20 % sobre la referencia
MIN_HORAS_COMPARABLES = 48         # Evita inferir patrones a partir de pocas horas
MIN_FRACCION_HORAS = 0.60          # Mayoría sustancial de horas elevadas
MIN_DIAS_PERSISTENCIA = 7
MIN_FRACCION_DIAS = 0.70
UMBRAL_NOCTURNO = 0.50             # Consumo nocturno >= 50 % sobre referencia
MIN_HORAS_NOCTURNAS = 24


def describir_patrones(pdf: pd.DataFrame, anio: int, anio_base: int) -> tuple[list[str], str]:
    """Etiquetas descriptivas basadas en lecturas HORARIAS pareadas.

    Utiliza exclusivamente el periodo elegido (no agrega meses). Los criterios
    son exploratorios y no identifican por sí solos fugas ni otras causas.
    """
    if anio <= anio_base:
        return ["Referencia histórica"], (
            "Este periodo pertenece al año base: la comparación utiliza datos del "
            "mismo conjunto histórico y no constituye una detección independiente."
        )
    pares = pdf.loc[
        pdf["consumo_m3"].notna() & pdf["esperado_m3"].notna()
    ].copy()
    if len(pares) < MIN_HORAS_COMPARABLES:
        return ["Evidencia insuficiente"], (
            f"Solo se dispone de {len(pares)} horas con consumo observado y "
            "referencia comparables. No se clasificó el patrón."
        )
    # El patrón histórico puede acercarse a cero. Evitar ratios inestables y
    # exigir al menos 0.2 m³ de diferencia absoluta para señalar una hora.
    pares["exceso"] = pares["consumo_m3"] - pares["esperado_m3"]
    pares["hora_elevada"] = (
        (pares["exceso"] >= 0.20) &
        (pares["consumo_m3"] >= pares["esperado_m3"] * (1 + UMBRAL_HORA))
    )
    n = len(pares)
    n_elevadas = int(pares["hora_elevada"].sum())
    fraccion = n_elevadas / n
    pares["dia"] = pares["fecha_hora"].dt.date
    dias = pares.groupby("dia").agg(
        horas=("hora_elevada", "size"),
        elevadas=("hora_elevada", "sum"),
    )
    # Un día solo cuenta si hay suficientes horas comparables.
    dias = dias[dias["horas"] >= 18]
    dias_elevados = int((dias["elevadas"] / dias["horas"] >= 0.60).sum())
    persistente = (len(dias) >= MIN_DIAS_PERSISTENCIA and
                   dias_elevados >= MIN_DIAS_PERSISTENCIA and
                   dias_elevados / len(dias) >= MIN_FRACCION_DIAS)
    noche = pares[pares["fecha_hora"].dt.hour < 6]
    nocturno = False
    if len(noche) >= MIN_HORAS_NOCTURNAS:
        # También exige evidencia de diferencia en volumen, no solo un ratio.
        nocturno = (float(noche["consumo_m3"].sum()) >=
                    (1 + UMBRAL_NOCTURNO) * float(noche["esperado_m3"].sum())
                    and float(noche["exceso"].mean()) >= 0.20)

    etiquetas = []
    if persistente:
        etiquetas.append("Incremento sostenido")
    if nocturno:
        etiquetas.append("Consumo nocturno alto")
    if fraccion >= MIN_FRACCION_HORAS and not persistente:
        etiquetas.append("Patrón operativo anómalo")
    if not etiquetas:
        etiquetas.append("Sin patrón destacado")

    descripcion = (
        f"En {n_elevadas} de {n} horas comparables ({fraccion:.0%}), "
        "el consumo observado superó en al menos 20 % la referencia histórica "
        "y en un mínimo de 0.20 m³. "
    )
    if persistente:
        descripcion += (
            f"El incremento se mantuvo en {dias_elevados} de {len(dias)} días "
            "con lecturas suficientemente completas. "
        )
    if nocturno:
        descripcion += (
            "También se observó un consumo nocturno (00:00–05:59) "
            "considerablemente superior al patrón esperado. "
        )
    if fraccion >= MIN_FRACCION_HORAS and not persistente:
        descripcion += "La elevación afecta a una proporción importante de horas. "
    if etiquetas == ["Sin patrón destacado"]:
        descripcion += "No se alcanzaron los umbrales exploratorios de las etiquetas. "
    descripcion += (
        "Son señales de revisión, no una confirmación de fuga ni de causa específica."
    )
    return etiquetas, descripcion


def mostrar_interpretacion(pdf: pd.DataFrame, anio: int, anio_base: int) -> None:
    """Resumen explicativo, sin cambios en el CSS ni en el tablero principal."""
    etiquetas, mensaje = describir_patrones(pdf, anio, anio_base)
    st.markdown("**Interpretación automática del patrón**")
    etiquetas_html = " ".join(
        '<span style="display:inline-block;background:#EAF5FC;'
        'border:1px solid #C6E2F2;border-radius:14px;'
        'color:#056DA8;font-size:12px;font-weight:650;'
        'padding:5px 11px;margin:0 6px 6px 0">'
        + __import__("html").escape(etiqueta) + '</span>'
        for etiqueta in etiquetas
    )
    st.markdown(etiquetas_html, unsafe_allow_html=True)
    st.info(mensaje)
    st.caption("Criterios exploratorios: +20 % y +0.20 m³ por hora; persistencia "
               "en al menos 7 días; señal nocturna a partir de +50 %. "
               "Requieren calibración con datos reales y validación del especialista.")


def pantalla_consumos(spark, ruta: str, tipo_lectura: str, anio_base: int,
                      ficha: pd.DataFrame, version_fuente: str, suministro_inicial: str):
    st.markdown('<div class="gu-head">💧 WARMIYAKU | ANÁLISIS DE CONSUMO DE CLIENTES ESPECIALES DE SEDAPAL</div>',
                unsafe_allow_html=True)
    st.markdown('<div class="gu-board-title">DETALLE DE CONSUMOS POR SUMINISTRO</div>',
                unsafe_allow_html=True)
    if not ruta:
        st.info("La vista horaria requiere una fuente configurada de lecturas horarias.")
        return
    codigos = ficha.index.tolist()
    if not codigos:
        st.warning("No hay suministros disponibles.")
        return
    inicial = suministro_inicial if suministro_inicial in codigos else codigos[0]
    seleccion = st.selectbox("Seleccionar suministro", codigos,
                             index=codigos.index(inicial), key="consumos_suministro")
    dato = ficha.loc[seleccion]
    st.caption(f"Distrito: {dato['distrito']}  ·  Medidor: {dato['medidor']}  ·  Categoría: {dato['tarifa']}")

    a, b, c = st.columns([1, 1, 2])
    with a:
        anio = st.selectbox("Año de consulta", [2026, 2025], index=0)
    with b:
        mes = st.selectbox("Mes de consulta", list(range(1, 13)), index=7,
                            format_func=lambda n: ["Enero", "Febrero", "Marzo", "Abril", "Mayo", "Junio", "Julio", "Agosto", "Septiembre", "Octubre", "Noviembre", "Diciembre"][n-1])
    with c:
        escala = st.radio("Vista", ["Por día", "Por hora"], horizontal=True)

    with st.spinner("Analizando el patrón horario con PySpark..."):
        pdf = detalle_horario(spark, ruta, tipo_lectura, anio_base,
                              seleccion, anio, mes, version_fuente)
    if pdf.empty:
        st.info("No hay lecturas para ese suministro y periodo.")
        return

    horas = len(pdf)
    observadas = int(pdf["consumo_m3"].notna().sum())
    observado = float(pdf["consumo_m3"].sum())
    esperado = float(pdf["esperado_m3"].sum()) if pdf["esperado_m3"].notna().all() else None
    desviacion = ((observado / esperado - 1) * 100) if esperado and esperado > 0 else None
    periodo_ini = pdf["fecha_hora"].min()
    periodo_fin = pdf["fecha_hora"].max()
    # No interpretar un mes incompleto como caída de consumo.
    dias_mes = pd.Period(f"{anio}-{mes:02d}", freq="M").days_in_month
    completo = (periodo_ini.day == 1 and periodo_ini.hour == 0
                and periodo_fin.day == dias_mes and periodo_fin.hour == 23
                and observadas == dias_mes * 24)
    moneda = str(dato["tarifa"])
    costo = factura_estimada(moneda, observado)["total"] if completo else None
    costo_ref = factura_estimada(moneda, esperado)["total"] if completo and esperado is not None else None
    impacto = float(costo - costo_ref) if costo is not None and costo_ref is not None else None

    cols = st.columns(4)
    cols[0].metric("Volumen de consumo", f"{observado:,.2f} m³")
    cols[1].metric("Impacto económico estimado", _sol(impacto) if impacto is not None else "No disponible")
    cols[2].metric("Desviación del consumo", f"{desviacion:+.1f} %" if desviacion is not None else "Sin referencia")
    cols[3].metric("Datos históricos", f"{anio_base} · {observadas} h")

    if not completo:
        st.warning("Periodo incompleto: se muestra el volumen de las lecturas disponibles. No se calcula una factura mensual ni un sobrecosto facturable.")
    if esperado is None:
        st.info("No hay un patrón histórico completo para comparar este periodo.")

    if escala == "Por día":
        graf = pdf.assign(dia=pdf["fecha_hora"].dt.strftime("%d/%m"))
        graf = graf.groupby("dia", sort=False)[["consumo_m3", "esperado_m3"]].sum(min_count=1).reset_index()
        x = graf["dia"]
    else:
        graf = pdf
        x = graf["fecha_hora"]
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=x, y=graf["consumo_m3"], name="Consumo registrado",
                             mode="lines", line=dict(color="#7350BF", width=2.6)))
    fig.add_trace(go.Scatter(x=x, y=graf["esperado_m3"], name="Patrón histórico esperado",
                             mode="lines", line=dict(color="#B7A6CF", dash="dash", width=2)))
    fig.update_layout(height=355, margin=dict(l=10, r=10, t=20, b=12),
                      plot_bgcolor="white", paper_bgcolor="white",
                      yaxis_title="Consumo (m³)", legend=dict(orientation="h", y=1.16))
    st.plotly_chart(fig, width="stretch", config={"displayModeBar": False})
    st.caption("Patrón de referencia: media de las horas comparables de 2025 (mismo mes, día de semana y hora). En 2025 la comparación es interna a la muestra; no equivale a validación fuera de muestra.")

    # Interpretación automática; utiliza las horas del periodo, no el gráfico agregado.
    mostrar_interpretacion(pdf, anio, anio_base)

    st.markdown("#### Resumen económico del periodo")
    if completo:
        st.write(f"**Factura estimada del volumen observado:** {_sol(float(costo))}")
        if costo_ref is not None:
            st.write(f"**Factura estimada del consumo esperado:** {_sol(float(costo_ref))}")
            st.write(f"**Diferencia estimada:** {_sol(impacto)}")
        st.caption("Estimaciones con T03/T04/T05, agua potable, saneamiento, S/ 6.30 de cargo fijo e IGV 18 %. No son recibos oficiales ni sustituyen la facturación anterior real.")
    else:
        st.info("La estimación de factura mensual se habilitará cuando existan lecturas completas del mes. Las fechas reales del ciclo de facturación aún están pendientes.")
    st.caption("El análisis describe posibles anomalías; cualquier fuga o causa específica requiere validación del especialista.")
