"""Registro local de decisiones del especialista: prototipo WARMIYAKU.

Almacena decisiones persistentes en SQLite. Para operación institucional se
requieren autenticación, control de acceso, auditoría y almacenamiento central.
"""
from __future__ import annotations

import sqlite3
from datetime import datetime
from pathlib import Path
import pandas as pd
import streamlit as st

ESTADOS = ["Pendiente", "Pendiente de revisión", "En evaluación", "Confirmado", "Descartado"]
CAUSAS = ["Por determinar", "Fuga confirmada", "Incremento injustificado confirmado", "Cambio de actividad", "Problema de medición", "Otra causa"]
CAUSAS_NOTIFICABLES = {"Fuga confirmada", "Incremento injustificado confirmado"}


def _conexion(ruta: Path):
    con = sqlite3.connect(str(ruta), timeout=15)
    con.execute("PRAGMA busy_timeout = 15000")
    con.execute("""CREATE TABLE IF NOT EXISTS decisiones (
        suministro TEXT NOT NULL,
        periodo TEXT NOT NULL,
        estado TEXT NOT NULL,
        causa TEXT NOT NULL,
        responsable TEXT NOT NULL,
        observacion TEXT NOT NULL,
        actualizado TEXT NOT NULL,
        PRIMARY KEY(suministro, periodo)
    )""")
    con.execute("""CREATE TABLE IF NOT EXISTS historial (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        suministro TEXT NOT NULL,
        periodo TEXT NOT NULL,
        estado TEXT NOT NULL,
        causa TEXT NOT NULL,
        responsable TEXT NOT NULL,
        observacion TEXT NOT NULL,
        fecha TEXT NOT NULL
    )""")
    return con


def obtener_decision(ruta: Path, suministro: str, periodo: str) -> dict:
    with _conexion(ruta) as con:
        row = con.execute("SELECT estado, causa, responsable, observacion, actualizado FROM decisiones WHERE suministro=? AND periodo=?", (suministro, periodo)).fetchone()
    if not row:
        return {"estado": ESTADOS[0], "causa": CAUSAS[0], "responsable": "", "observacion": "", "actualizado": ""}
    return dict(zip(["estado", "causa", "responsable", "observacion", "actualizado"], row))


def guardar_decision(ruta: Path, suministro: str, periodo: str, estado: str,
                     causa: str, responsable: str, observacion: str) -> None:
    if estado not in ESTADOS or causa not in CAUSAS:
        raise ValueError("Estado o causa no admitidos")
    if not responsable.strip() or len(observacion.strip()) < 12:
        raise ValueError("Indica el especialista y una justificación de al menos 12 caracteres")
    if estado == "Confirmado" and causa not in CAUSAS_NOTIFICABLES:
        raise ValueError("Para confirmar el caso debe verificarse una fuga o un incremento injustificado")
    if estado == "Descartado" and causa == "Por determinar":
        raise ValueError("Indica una causa de descarte o selecciona 'Otra causa'")
    ahora = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    with _conexion(ruta) as con:
        con.execute("""INSERT INTO decisiones VALUES (?,?,?,?,?,?,?)
            ON CONFLICT(suministro,periodo) DO UPDATE SET estado=excluded.estado,
            causa=excluded.causa, responsable=excluded.responsable,
            observacion=excluded.observacion, actualizado=excluded.actualizado""",
            (suministro, periodo, estado, causa, responsable.strip(), observacion.strip(), ahora))
        con.execute("INSERT INTO historial (suministro,periodo,estado,causa,responsable,observacion,fecha) VALUES (?,?,?,?,?,?,?)",
                    (suministro, periodo, estado, causa, responsable.strip(), observacion.strip(), ahora))


def historial_caso(ruta: Path, suministro: str, periodo: str) -> pd.DataFrame:
    with _conexion(ruta) as con:
        rows = con.execute("SELECT fecha,estado,causa,responsable,observacion FROM historial WHERE suministro=? AND periodo=? ORDER BY id DESC", (suministro, periodo)).fetchall()
    return pd.DataFrame(rows, columns=["Fecha", "Estado", "Causa", "Especialista", "Justificación"])


def pantalla_casos(casos: pd.DataFrame, periodo: str, ruta: Path, predeterminado: str = ""):
    st.markdown('<div class="gu-head">💧 WARMIYAKU | ANÁLISIS DE CONSUMO DE CLIENTES ESPECIALES DE SEDAPAL</div>', unsafe_allow_html=True)
    st.markdown('<div class="gu-board-title">GESTIÓN Y VALIDACIÓN DE CASOS</div>', unsafe_allow_html=True)
    st.caption("Las decisiones del especialista se guardan en este equipo. Un caso descartado desaparece de la lista de casos activos, pero permanece en el historial.")
    if casos.empty:
        st.info("No existen anomalías priorizadas para el último periodo disponible.")
        return
    listado = casos.copy()
    listado["Estado"] = listado["suministro"].map(lambda s: obtener_decision(ruta, s, periodo)["estado"])
    activos = listado[listado["Estado"] != "Descartado"].copy()
    tab_activos, tab_descartados = st.tabs(["Casos activos", "Historial de descartados"])
    with tab_activos:
        if activos.empty:
            st.success("No quedan casos activos para este periodo.")
        else:
            st.dataframe(activos.rename(columns={"suministro":"Suministro", "prioridad":"Prioridad", "distrito":"Distrito", "consumo_m3":"Consumo (m³)", "variacion_pct":"Desviación (%)"}), hide_index=True, use_container_width=True)
    with tab_descartados:
        descartados = listado[listado["Estado"] == "Descartado"].copy()
        if descartados.empty:
            st.caption("Todavía no se han descartado casos.")
        else:
            st.dataframe(descartados[["suministro","distrito","Estado"]], hide_index=True)
    opciones = listado["suministro"].tolist()
    elegido = st.selectbox("Suministro para evaluar o revisar historial", opciones, index=opciones.index(predeterminado) if predeterminado in opciones else 0)
    info = listado[listado["suministro"] == elegido].iloc[0]
    decision = obtener_decision(ruta, elegido, periodo)
    st.info(f"Prioridad: {info['prioridad']} · Consumo: {info['consumo_m3']:,.2f} m³ · Desviación: {info['variacion_pct']:+.1f} % · Estado: {decision['estado']}")
    with st.form("formulario_caso"):
        nuevo_estado = st.selectbox("Estado del caso", ESTADOS, index=ESTADOS.index(decision["estado"]))
        causa = st.selectbox("Causa evaluada o confirmada", CAUSAS, index=CAUSAS.index(decision["causa"]) if decision["causa"] in CAUSAS else 0)
        responsable = st.text_input("Especialista responsable", value=decision["responsable"], max_chars=120)
        observacion = st.text_area("Evidencia y justificación", value=decision["observacion"], height=110)
        guardar = st.form_submit_button("Guardar evaluación", type="primary")
    if guardar:
        try:
            guardar_decision(ruta, elegido, periodo, nuevo_estado, causa, responsable, observacion)
            st.success("Evaluación registrada. El estado se conservará al actualizar la aplicación.")
            st.rerun()
        except ValueError as exc:
            st.error(str(exc))
    st.markdown("**Historial de decisiones**")
    historia = historial_caso(ruta, elegido, periodo)
    if historia.empty:
        st.caption("Este caso aún no tiene decisiones registradas.")
    else:
        st.dataframe(historia, hide_index=True, use_container_width=True)
    if decision["estado"] == "Confirmado" and decision["causa"] in CAUSAS_NOTIFICABLES:
        st.markdown(f"[Preparar aviso preventivo en Reportes](?vista=reportes&suministro={elegido})")
