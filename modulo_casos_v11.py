"""WARMIYAKU — Casos V9 (prueba separada).

Mantiene decisiones e historial en SQLite. Añade tipo de alarma con migración
compatible. Lee datos de auditoría V9 únicamente para el detalle informativo.
No utiliza DS07 para puntuar ni para confirmar causas.
"""
from __future__ import annotations

import csv
import math
import sqlite3
from datetime import datetime
from pathlib import Path
from urllib.parse import quote

import pandas as pd
import streamlit as st

ESTADOS = ["Pendiente", "En evaluación", "Confirmado", "Descartado"]
ESTADO_ANTERIOR = "Pendiente de revisión"  # legado: no se borran ni reescriben decisiones anteriores
CAUSAS = ["Por determinar", "Fuga confirmada", "Incremento injustificado confirmado", "Cambio de actividad", "Problema de medición", "Otra causa"]
CAUSAS_NOTIFICABLES = {"Fuga confirmada", "Incremento injustificado confirmado"}
ALARMAS_CONSUMO = ["Incremento de caudal", "Posible fuga después del medidor"]
ALARMAS_MEDIDOR = ["Ausencia de registros", "Flujo inverso", "Posible manipulación", "Cobertura crítica", "Batería baja"]
ALARMAS = ALARMAS_CONSUMO + ALARMAS_MEDIDOR
SIN_ALARMA = "Sin seleccionar"


def _conexion(ruta: Path):
    ruta.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(str(ruta), timeout=15)
    con.execute("PRAGMA busy_timeout = 15000")
    con.execute("""CREATE TABLE IF NOT EXISTS decisiones (
        suministro TEXT NOT NULL, periodo TEXT NOT NULL, estado TEXT NOT NULL,
        causa TEXT NOT NULL, responsable TEXT NOT NULL, observacion TEXT NOT NULL,
        actualizado TEXT NOT NULL, PRIMARY KEY(suministro, periodo))""")
    con.execute("""CREATE TABLE IF NOT EXISTS historial (
        id INTEGER PRIMARY KEY AUTOINCREMENT, suministro TEXT NOT NULL,
        periodo TEXT NOT NULL, estado TEXT NOT NULL, causa TEXT NOT NULL,
        responsable TEXT NOT NULL, observacion TEXT NOT NULL, fecha TEXT NOT NULL)""")
    # Solo añadimos la columna si no existe: jamás se borran o recrean tablas.
    for tabla in ("decisiones", "historial"):
        columnas = {fila[1] for fila in con.execute(f'PRAGMA table_info({tabla})')}
        if "tipo_alarma" not in columnas:
            con.execute(f"ALTER TABLE {tabla} ADD COLUMN tipo_alarma TEXT NOT NULL DEFAULT ''")
    con.commit()
    return con


def preparar_bd_prueba(original: Path, prueba: Path):
    """Copia consistente del SQLite operativo SOLO en el primer arranque de prueba."""
    if prueba.exists():
        return
    prueba.parent.mkdir(parents=True, exist_ok=True)
    if original.is_file():
        # SQLite backup copia también datos confirmados en el WAL, si existe.
        with sqlite3.connect(str(original)) as src:
            with sqlite3.connect(str(prueba)) as dst:
                src.backup(dst)


def obtener_decision(ruta: Path, suministro: str, periodo: str) -> dict:
    with _conexion(ruta) as con:
        row = con.execute("""SELECT estado, causa, responsable, observacion, actualizado, tipo_alarma
                             FROM decisiones WHERE suministro=? AND periodo=?""",
                          (suministro, periodo)).fetchone()
    columnas = ["estado", "causa", "responsable", "observacion", "actualizado", "tipo_alarma"]
    if not row:
        return {"estado": ESTADOS[0], "causa": CAUSAS[0], "responsable": "",
                "observacion": "", "actualizado": "", "tipo_alarma": ""}
    return dict(zip(columnas, row))


def guardar_decision(ruta: Path, suministro: str, periodo: str, estado: str,
                     causa: str, responsable: str, observacion: str,
                     tipo_alarma: str = "") -> None:
    if estado not in ESTADOS or causa not in CAUSAS:
        raise ValueError("Estado o causa no admitidos")
    if tipo_alarma and tipo_alarma not in ALARMAS:
        raise ValueError("Tipo de alarma no admitido")
    if not responsable.strip() or len(observacion.strip()) < 12:
        raise ValueError("Indica el especialista y una justificación de al menos 12 caracteres")
    if estado == "Confirmado" and causa not in CAUSAS_NOTIFICABLES:
        raise ValueError("Para confirmar el caso debe verificarse una fuga o un incremento injustificado")
    if estado == "Descartado" and causa == "Por determinar":
        raise ValueError("Indica una causa de descarte o selecciona 'Otra causa'")
    ahora = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    with _conexion(ruta) as con:
        con.execute("""INSERT INTO decisiones
            (suministro,periodo,estado,causa,responsable,observacion,actualizado,tipo_alarma)
            VALUES (?,?,?,?,?,?,?,?)
            ON CONFLICT(suministro,periodo) DO UPDATE SET
            estado=excluded.estado, causa=excluded.causa,
            responsable=excluded.responsable, observacion=excluded.observacion,
            actualizado=excluded.actualizado, tipo_alarma=excluded.tipo_alarma""",
            (suministro, periodo, estado, causa, responsable.strip(), observacion.strip(), ahora, tipo_alarma))
        con.execute("""INSERT INTO historial
            (suministro,periodo,estado,causa,responsable,observacion,fecha,tipo_alarma)
            VALUES (?,?,?,?,?,?,?,?)""",
            (suministro, periodo, estado, causa, responsable.strip(), observacion.strip(), ahora, tipo_alarma))


def historial_caso(ruta: Path, suministro: str, periodo: str) -> pd.DataFrame:
    with _conexion(ruta) as con:
        rows = con.execute("""SELECT fecha,estado,tipo_alarma,causa,responsable,observacion
                              FROM historial WHERE suministro=? AND periodo=? ORDER BY id DESC""",
                           (suministro, periodo)).fetchall()
    return pd.DataFrame(rows, columns=["Fecha", "Estado", "Tipo de alarma", "Causa", "Especialista", "Justificación"])


def _numero(valor):
    try:
        numero = float(valor)
        return numero if math.isfinite(numero) else None
    except (ValueError, TypeError):
        return None


def _presentar_num(valor, sufijo="", decimales=2):
    v = _numero(valor)
    return f"{v:,.{decimales}f}{sufijo}" if v is not None else "No disponible"


@st.cache_data(show_spinner=False, max_entries=3)
def _leer_auditoria_v9(ruta: str, version_archivo: str):
    """Detalle sin inferSchema para evitar convertir T03/T04/T05 en horas."""
    with open(ruta, "r", encoding="utf-8-sig", newline="") as archivo:
        lector = csv.DictReader(archivo)
        if not {"suministro", "cod_tarifa", "ipw_experimental"}.issubset(lector.fieldnames or []):
            raise ValueError("El archivo de auditoría V9 no tiene las columnas requeridas")
        return {r["suministro"]: r for r in lector if r.get("suministro")}


def _detalle_prioridad(info: pd.Series, suministro: str, ruta: Path):
    auditoria = ruta.parent / "DATOS" / "validacion" / "ipw_v9_consolidado" / "auditoria_1453_suministros.csv"
    with st.expander("Detalle de prioridad · cinco variables del IPW", expanded=False):
        if not auditoria.is_file():
            st.info("No se encuentra la auditoría V9. La evaluación del especialista puede continuar sin inventar puntajes.")
            return
        stat = auditoria.stat()
        registro = _leer_auditoria_v9(str(auditoria), f"{stat.st_mtime_ns}:{stat.st_size}").get(suministro)
        if not registro:
            st.info("No hay detalle IPW V9 para este suministro. La fuente actual puede ser de demostración.")
            return
        if registro.get("prioridad_o_estado") not in ("Alta", "Media", "Baja"):
            st.warning("Este suministro no tiene prioridad experimental asignada: comprobar su diagnóstico.")
        impacto_min = registro.get("escenario_agua_min_s_igv")
        impacto_max = registro.get("escenario_agua_max_s_igv")
        indicador = [
            ("Impacto económico", f"S/ {_presentar_num(impacto_min)} a S/ {_presentar_num(impacto_max)} (solo agua e IGV, referencial)", "E", 30),
            ("Volumen excedente", _presentar_num(registro.get("exceso_m3"), " m³"), "V", 25),
            ("Persistencia", _presentar_num(registro.get("persistencia_h_medidas"), " horas medidas"), "P", 20),
            ("Desviación", _presentar_num(registro.get("variacion_pct"), " %"), "D", 20),
            ("Categoría tarifaria", registro.get("cod_tarifa") or "No disponible", "C", 5),
        ]
        for nombre, valor, campo, peso in indicador:
            puntaje = _numero(registro.get(campo))
            aporte = f" · Puntuación {puntaje:.2f}/100 · Aporte {puntaje * peso / 100:.2f} puntos" if puntaje is not None else ""
            st.markdown(f"**{nombre}:** {valor}{aporte}")
        st.markdown(f"**IPW experimental total:** {_presentar_num(registro.get('ipw_experimental'), ' / 100')}")
        st.caption("Estimaciones para intervalos observados entre el 24 y el 30 de octubre de 2026. "
                   "Los umbrales no están calibrados; no son facturación oficial ni prueba de fuga. "
                   "Los periodos sin lecturas no equivalen a consumo cero.")


def pantalla_casos(casos: pd.DataFrame, periodo: str, ruta: Path, predeterminado: str = ""):
    st.markdown('<div class="gu-head">💧 WARMIYAKU | ANÁLISIS DE CONSUMO DE CLIENTES ESPECIALES DE SEDAPAL</div>', unsafe_allow_html=True)
    st.markdown('<div class="gu-board-title">GESTIÓN Y VALIDACIÓN DE CASOS</div>', unsafe_allow_html=True)
    st.markdown('<div style="height: 12px" aria-hidden="true"></div>', unsafe_allow_html=True)
    if casos.empty:
        st.info("No existen anomalías priorizadas para el último periodo disponible.")
        return
    listado = casos.copy()
    listado["Estado"] = listado["suministro"].map(
        lambda s: "Pendiente" if obtener_decision(ruta, s, periodo)["estado"] == ESTADO_ANTERIOR
        else obtener_decision(ruta, s, periodo)["estado"])
    activos = listado[listado["Estado"] != "Descartado"].copy()
    tab_activos, tab_descartados = st.tabs(["Casos activos", "Historial de descartados"])
    renombre = {"suministro": "Suministro", "prioridad": "Prioridad", "distrito": "Distrito",
                "consumo_m3": "Consumo (m³)", "consumo_esperado_m3": "Consumo esperado (m³)",
                "variacion_pct": "Desviación (%)"}
    columnas_tabla = ["Prioridad", "Suministro", "Distrito", "Consumo (m³)",
                      "Consumo esperado (m³)", "Desviación (%)", "Estado"]
    with tab_activos:
        if activos.empty:
            st.success("No quedan casos activos para este periodo.")
        else:
            vista = activos.rename(columns=renombre)
            st.dataframe(vista[[c for c in columnas_tabla if c in vista.columns]], hide_index=True, use_container_width=True)
    with tab_descartados:
        descartados = listado[listado["Estado"] == "Descartado"].copy()
        if descartados.empty:
            st.caption("Todavía no se han descartado casos.")
        else:
            st.dataframe(descartados[["suministro", "distrito", "Estado"]], hide_index=True, use_container_width=True)

    opciones = listado["suministro"].tolist()
    elegido = st.selectbox("Suministro para evaluar o revisar historial", opciones,
                           index=opciones.index(predeterminado) if predeterminado in opciones else 0)
    info = listado[listado["suministro"] == elegido].iloc[0]
    decision = obtener_decision(ruta, elegido, periodo)
    st.markdown(f"**Prioridad:** {info['prioridad']} · **Consumo:** {_presentar_num(info.get('consumo_m3'), ' m³')} · "
                f"**Desviación:** {_presentar_num(info.get('variacion_pct'), ' %', 1)} · **Estado:** {'Pendiente' if decision['estado'] == ESTADO_ANTERIOR else decision['estado']}")
    _detalle_prioridad(info, elegido, ruta)

    with st.form("formulario_caso"):
        # Usamos encabezados de texto explícitos porque los estilos CSS de WARMIYAKU
        # pueden ocultar las etiquetas nativas de los selectbox.
        st.markdown("**Estado del caso**")
        estado_previo = "Pendiente" if decision["estado"] == ESTADO_ANTERIOR else decision["estado"]
        nuevo_estado = st.selectbox("Estado del caso", ESTADOS,
                                    index=ESTADOS.index(estado_previo) if estado_previo in ESTADOS else 0,
                                    label_visibility="collapsed")
        st.markdown("**Tipo de alarma evaluado**")
        opciones_alarma = [SIN_ALARMA] + ALARMAS
        previo = decision.get("tipo_alarma", "")
        tipo_alarma = st.selectbox("Tipo de alarma evaluado", opciones_alarma,
                                   index=opciones_alarma.index(previo) if previo in ALARMAS else 0,
                                   label_visibility="collapsed")
        st.markdown("**Causa identificada**")
        causa = st.selectbox("Causa identificada", CAUSAS,
                             index=CAUSAS.index(decision["causa"]) if decision["causa"] in CAUSAS else 0,
                             label_visibility="collapsed")
        responsable = st.text_input("Especialista responsable", value=decision["responsable"], max_chars=120)
        observacion = st.text_area("Evidencia y justificación", value=decision["observacion"], height=110)
        guardar = st.form_submit_button("Guardar evaluación", type="primary")
    if guardar:
        try:
            guardar_decision(ruta, elegido, periodo, nuevo_estado, causa, responsable,
                             observacion, "" if tipo_alarma == SIN_ALARMA else tipo_alarma)
            st.success("Evaluación registrada. El estado y tipo de alarma se conservarán al actualizar.")
            st.rerun()
        except ValueError as exc:
            st.error(str(exc))
    st.markdown("**Historial de decisiones**")
    historia = historial_caso(ruta, elegido, periodo)
    if not historia.empty:
        st.dataframe(historia, hide_index=True, use_container_width=True)
    # Acceso directo al mismo suministro en Reportes, incluso durante la evaluación.
    # Reportes impide descargar o notificar hasta que la causa sea confirmada.
    enlace = f"?vista=reportes&suministro={quote(elegido, safe='')}"
    if decision["estado"] == "Confirmado" and decision["causa"] in CAUSAS_NOTIFICABLES:
        st.markdown(f"[Preparar aviso preventivo en Reportes]({enlace})")
    else:
        st.markdown(f"[Ver borrador en Reportes]({enlace})")
