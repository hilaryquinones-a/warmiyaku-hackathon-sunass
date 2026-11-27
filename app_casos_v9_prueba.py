"""WARMIYAKU | Tablero de consumo de clientes especiales de Sedapal (versión PySpark).

Toda la lectura y el cálculo (normalización, variación mensual, promedio del año
base y priorización) se hacen en Spark. A Streamlit solo llegan resultados
pequeños: el catálogo de suministros, la serie del suministro elegido y la tabla
de casos. Los datos se vuelven a leer cada WARMIYAKU_REFRESCO_SEG segundos.

Ejecutar:  python -m streamlit run app.py
Fuentes (variable WARMIYAKU_FUENTE):
  excel    -> DS01.xlsx y DS02.xlsx junto a app.py (desarrollo / maqueta)
  jdbc     -> tabla o vista de la base de datos en tiempo real
  delta    -> tabla Delta Lake (ruta en WARMIYAKU_RUTA)
  parquet  -> carpeta Parquet (ruta en WARMIYAKU_RUTA)
"""
from __future__ import annotations

import html
import math
import os
import sys
import threading
import time
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from urllib.parse import quote

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from datos_horarios import leer_horario, consumos_mensuales_con_patron
from tarifas import factura_spark
from modulo_consumos import pantalla_consumos
from modulo_casos_v9_prueba import pantalla_casos, preparar_bd_prueba
from modulo_reportes import pantalla_reportes

# En Windows evita que Spark use un Python distinto al del entorno virtual.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

BASE = Path(__file__).resolve().parent


# -----------------------------------------------------------------------------
# Configuración (todo se puede cambiar con variables de entorno)
# -----------------------------------------------------------------------------
def _env(nombre: str, defecto: str) -> str:
    return os.getenv(f"WARMIYAKU_{nombre}", defecto)


# Por defecto usa la simulación horaria si está en la carpeta.
# Para recuperar la maqueta antigua: WARMIYAKU_FUENTE=excel.
FUENTE = _env("FUENTE", "horario_csv" if (BASE / "lecturas_horarias.csv").exists() else "excel").lower()
TIPO_LECTURA = _env("TIPO_LECTURA", "intervalo").lower()
ARCHIVO_HORARIO = _env("ARCHIVO_HORARIO", str(BASE / "lecturas_horarias.csv"))
REFRESCO_SEG = int(_env("REFRESCO_SEG", "60"))      # cada cuánto se relee la fuente
ANIO_BASE = int(_env("ANIO_BASE", "2025"))           # año del promedio de referencia
UMBRAL_ALTA = float(_env("UMBRAL_ALTA", "100"))      # |variación| % mínima por nivel
UMBRAL_MEDIA = float(_env("UMBRAL_MEDIA", "50"))
UMBRAL_BAJA = float(_env("UMBRAL_BAJA", "20"))
MAX_CASOS = int(_env("MAX_CASOS", "10"))
V9_TABLA = BASE / "DATOS" / "validacion" / "ipw_v9_consolidado" / "tabla_tablero_7_columnas_EXPERIMENTAL.csv"
SUMINISTRO_INICIAL = _env("SUMINISTRO_INICIAL", "SUM-000116")
# Para el pitch se pueden fijar los casos: "SUM-001536:Alta,SUM-000116:Media,SUM-000645:Baja"
CASOS_FIJOS = _env("CASOS_FIJOS", "")

# Fuente JDBC: la tabla/vista debe tener el esquema canónico (ver normalizar()).
JDBC_URL = _env("JDBC_URL", "")                      # p. ej. jdbc:postgresql://host:5432/sedapal
JDBC_TABLA = _env("JDBC_TABLA", "v_consumo_mensual")
JDBC_USUARIO = _env("JDBC_USUARIO", "")
JDBC_CLAVE = _env("JDBC_CLAVE", "")
JDBC_DRIVER = _env("JDBC_DRIVER", "org.postgresql.Driver")
JDBC_PAQUETE = _env("JDBC_PAQUETE", "")              # p. ej. org.postgresql:postgresql:42.7.4
RUTA_TABLA = _env("RUTA", "")

NIVELES = ("Alta", "Media", "Baja")
MESES_ES = ["Ene", "Feb", "Mar", "Abr", "May", "Jun",
            "Jul", "Ago", "Sep", "Oct", "Nov", "Dic"]

# Posición de las columnas mensuales de DS01 (encabezados repetidos en el Excel).
# 2025: columnas Excel E:P (índices 4:16) · 2026: columnas AP:AW (índices 41:49)
MAPA_DS01 = ([(4 + i, date(2025, i + 1, 1)) for i in range(12)]
             + [(41 + i, date(2026, i + 1, 1)) for i in range(8)])

st.set_page_config(
    page_title="WARMIYACU | Clientes especiales de Sedapal",
    page_icon="💧",
    layout="wide",
    initial_sidebar_state="expanded",
)


# -----------------------------------------------------------------------------
# Spark
# -----------------------------------------------------------------------------
@st.cache_resource(show_spinner=False)
def obtener_spark() -> SparkSession:
    """Una sola sesión de Spark compartida por todos los usuarios del tablero."""
    builder = (
        SparkSession.builder.appName("WARMIYAKU")
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        # Pocas particiones: los datos de clientes especiales no son masivos y
        # 200 particiones (valor por defecto) solo agregan latencia.
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE", "8"))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.sql.session.timeZone", "America/Lima")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if FUENTE == "jdbc" and JDBC_PAQUETE:
        builder = builder.config("spark.jars.packages", JDBC_PAQUETE)
    if FUENTE == "delta":
        builder = (builder
                   .config("spark.jars.packages", os.getenv("DELTA_PAQUETE", "io.delta:delta-spark_2.13:4.0.0"))
                   .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                   .config("spark.sql.catalog.spark_catalog",
                           "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


# -----------------------------------------------------------------------------
# Lectura de la fuente -> esquema canónico en formato largo
#   suministro | distrito | medidor | tarifa | tipo_medidor | periodo | consumo_m3
# Una fila por suministro y mes: así la base puede crecer mes a mes sin tocar
# el código (ya no hay columnas fijas por mes).
# -----------------------------------------------------------------------------
def _texto(valor) -> str | None:
    return None if pd.isna(valor) else str(valor).strip()


def leer_excel(spark: SparkSession) -> DataFrame:
    """Adaptador de desarrollo: DS01/DS02 en Excel (Spark no lee .xlsx nativamente)."""
    raw = pd.read_excel(BASE / "DS01.xlsx", header=None, dtype=object)
    if raw.shape[1] < 65 or raw.shape[0] < 4:
        raise ValueError("DS01 no tiene la estructura de 65 columnas esperada.")
    if str(raw.iat[2, 1]).strip() != "Suministro_publico":
        raise ValueError("DS01 tiene un encabezado distinto al archivo proporcionado.")

    filas = raw.iloc[3:]
    filas = filas[filas.iloc[:, 1].notna()]
    if filas.empty:
        raise ValueError("No hay suministros en DS01.")

    ficha = pd.DataFrame({
        "suministro": filas.iloc[:, 1].map(_texto),
        "distrito": filas.iloc[:, 2].map(_texto),
        "medidor": filas.iloc[:, 0].map(_texto),
        "tarifa": filas.iloc[:, 40].map(_texto),
    })
    partes = []
    for columna, periodo in MAPA_DS01:  # ancho -> largo
        parte = ficha.copy()
        parte["periodo"] = periodo
        parte["consumo_m3"] = pd.to_numeric(filas.iloc[:, columna], errors="coerce").astype(float)
        partes.append(parte)
    largo = pd.concat(partes, ignore_index=True)

    schema = ("suministro string, distrito string, medidor string, tarifa string, "
              "periodo date, consumo_m3 double")
    consumos = spark.createDataFrame(largo, schema=schema)

    ds02 = pd.read_excel(BASE / "DS02.xlsx")
    if {"Suministro_publico", "Meter Type"}.issubset(ds02.columns):
        tipos = (ds02[["Suministro_publico", "Meter Type"]]
                 .drop_duplicates(subset=["Suministro_publico"])
                 .rename(columns={"Suministro_publico": "suministro",
                                  "Meter Type": "tipo_medidor"}))
        tipos = tipos.assign(suministro=tipos["suministro"].map(_texto),
                             tipo_medidor=tipos["tipo_medidor"].map(_texto))
        tipos_sp = spark.createDataFrame(tipos, schema="suministro string, tipo_medidor string")
        # DS02 es pequeño: broadcast evita el shuffle del join.
        consumos = consumos.join(F.broadcast(tipos_sp), "suministro", "left")
    return consumos


def leer_jdbc(spark: SparkSession) -> DataFrame:
    if not JDBC_URL:
        raise ValueError("Falta WARMIYAKU_JDBC_URL para la fuente jdbc.")
    lector = (spark.read.format("jdbc")
              .option("url", JDBC_URL)
              .option("driver", JDBC_DRIVER)
              .option("fetchsize", "5000"))
    if JDBC_USUARIO:
        lector = lector.option("user", JDBC_USUARIO).option("password", JDBC_CLAVE)
    # Solo se piden las filas desde el año base: el filtro viaja a la base de datos.
    consulta = f"(SELECT * FROM {JDBC_TABLA} WHERE periodo >= DATE '{ANIO_BASE}-01-01') AS t"
    return lector.option("dbtable", consulta).load()


def leer_fuente(spark: SparkSession) -> DataFrame:
    if FUENTE == "horario_csv":
        return consumos_mensuales_con_patron(
            leer_horario(spark, ARCHIVO_HORARIO, TIPO_LECTURA), ANIO_BASE
        )
    if FUENTE == "excel":
        return leer_excel(spark)
    if FUENTE == "jdbc":
        return leer_jdbc(spark)
    if FUENTE in ("delta", "parquet"):
        if not RUTA_TABLA:
            raise ValueError("Falta WARMIYAKU_RUTA para la fuente delta/parquet.")
        return spark.read.format(FUENTE).load(RUTA_TABLA)
    raise ValueError(f"Fuente desconocida: {FUENTE}")


def normalizar(df: DataFrame) -> DataFrame:
    """Lleva cualquier fuente al esquema canónico y limpia tipos."""
    if "tipo_medidor" not in df.columns:
        df = df.withColumn("tipo_medidor", F.lit(None).cast("string"))
    consumo = F.col("consumo_m3").cast("double")
    # El histórico horario puede aportar un consumo esperado; Excel no lo contiene.
    if "consumo_esperado_m3" not in df.columns:
        df = df.withColumn("consumo_esperado_m3", F.lit(None).cast("double"))
    return (
        df.select(
            F.trim(F.col("suministro").cast("string")).alias("suministro"),
            F.initcap(F.trim(F.col("distrito").cast("string"))).alias("distrito"),
            F.trim(F.col("medidor").cast("string")).alias("medidor"),
            F.trim(F.col("tarifa").cast("string")).alias("tarifa"),
            F.trim(F.col("tipo_medidor").cast("string")).alias("tipo_medidor"),
            F.trunc(F.col("periodo").cast("date"), "month").alias("periodo"),
            F.when(F.isnan(consumo), None).otherwise(consumo).alias("consumo_m3"),
            F.col("consumo_esperado_m3").cast("double").alias("consumo_esperado_m3"),
        )
        .filter(F.col("suministro").isNotNull() & F.col("periodo").isNotNull())
        # Si la base repite un mes (recargas), se queda una sola fila por mes.
        .dropDuplicates(["suministro", "periodo"])
    )


def agregar_metricas(df: DataFrame) -> DataFrame:
    """Variación contra el mes anterior y promedio del año base, con ventanas."""
    por_mes = Window.partitionBy("suministro").orderBy("periodo")
    por_suministro = Window.partitionBy("suministro")
    anterior = F.lag("consumo_m3").over(por_mes)
    periodo_anterior = F.lag("periodo").over(por_mes)
    return (
        df.withColumn("consumo_anterior",
                      # Solo cuenta si el mes previo existe de verdad (sin huecos).
                      F.when(F.months_between("periodo", periodo_anterior) == 1, anterior))
        # Para CSV horario: desviación frente al patrón histórico por hora,
        # día de la semana y mes de 2025. Para Excel: variación mes a mes.
        .withColumn("referencia_m3",
                    F.coalesce(F.col("consumo_esperado_m3"), F.col("consumo_anterior")))
        .withColumn("variacion_pct",
                    F.when(F.col("referencia_m3").isNotNull()
                           & (F.col("referencia_m3") > 0)
                           & F.col("consumo_m3").isNotNull(),
                           (F.col("consumo_m3") / F.col("referencia_m3") - 1) * 100))
        .withColumn("promedio_base",
                    F.avg(F.when(F.year("periodo") == ANIO_BASE, F.col("consumo_m3")))
                    .over(por_suministro))
        # Facturación estimada de un mes completo; NO equivale a factura real.
        .withColumn("factura_estimada_soles", factura_spark(F.col("tarifa"), F.col("consumo_m3")))
        .withColumn("factura_referencia_soles", factura_spark(F.col("tarifa"), F.col("referencia_m3")))
        .withColumn("impacto_economico_soles",
                    F.round(F.col("factura_estimada_soles") - F.col("factura_referencia_soles"), 2))
    )


# -----------------------------------------------------------------------------
# Instantánea compartida: se relee la fuente cada REFRESCO_SEG segundos
# -----------------------------------------------------------------------------
@dataclass
class Instantanea:
    lock: threading.Lock = field(default_factory=threading.Lock)
    df: DataFrame | None = None
    huella: str = ""          # cambia solo si los datos cambian -> invalida cachés
    leido: datetime | None = None
    marca: float = 0.0
    error: str | None = None


@st.cache_resource(show_spinner=False)
def _contenedor() -> Instantanea:
    return Instantanea()


def instantanea() -> Instantanea:
    cont = _contenedor()
    with cont.lock:  # un solo usuario relee; los demás esperan y reutilizan
        if cont.df is not None and time.time() - cont.marca < REFRESCO_SEG:
            return cont
        try:
            nuevo = (agregar_metricas(normalizar(leer_fuente(obtener_spark())))
                     .persist(StorageLevel.MEMORY_AND_DISK))
            # Una sola acción materializa la caché y calcula la huella de los datos.
            resumen = nuevo.agg(
                F.count("*").alias("n"),
                F.sum("consumo_m3").alias("total"),
                F.max("periodo").alias("ultimo"),
                F.countDistinct("suministro").alias("sum"),
            ).first()
            huella = f"{resumen['n']}|{resumen['total']}|{resumen['ultimo']}|{resumen['sum']}"
            anterior = cont.df
            cont.df, cont.huella, cont.error = nuevo, huella, None
            if anterior is not None:
                anterior.unpersist()
        except Exception as exc:  # la fuente puede caerse; se conserva la última lectura
            cont.error = f"{type(exc).__name__}: {exc}"
            if cont.df is None:
                raise
        cont.leido = datetime.now()
        cont.marca = time.time()
    return cont


# -----------------------------------------------------------------------------
# Consultas: Spark calcula, a pandas solo llega lo que se muestra.
# El argumento `huella` hace que la caché se invalide solo cuando cambian los datos.
# -----------------------------------------------------------------------------
@st.cache_data(show_spinner=False, max_entries=4)
def consultar_catalogo(_df: DataFrame, huella: str) -> tuple[pd.DataFrame, list[date]]:
    ficha = (
        _df.groupBy("suministro").agg(
            # Atributos del registro más reciente de cada suministro.
            F.max_by("distrito", "periodo").alias("distrito"),
            F.max_by("medidor", "periodo").alias("medidor"),
            F.max_by("tarifa", "periodo").alias("tarifa"),
            F.max_by("tipo_medidor", "periodo").alias("tipo_medidor"),
            F.max("promedio_base").alias("promedio_base"),
        )
        .orderBy("suministro")
        .toPandas()
        .set_index("suministro")
    )
    periodos = [r["periodo"] for r in _df.select("periodo").distinct().orderBy("periodo").collect()]
    return ficha, periodos


@st.cache_data(show_spinner=False, max_entries=256)
def consultar_serie(_df: DataFrame, huella: str, codigo: str) -> pd.Series:
    pdf = (_df.filter(F.col("suministro") == codigo)
           .select("periodo", "consumo_m3").toPandas())
    return pdf.set_index("periodo")["consumo_m3"].astype(float)


def _casos_fijos() -> dict[str, str]:
    casos = {}
    for parte in CASOS_FIJOS.split(","):
        if ":" in parte:
            codigo, nivel = (p.strip() for p in parte.split(":", 1))
            if nivel.title() in NIVELES:
                casos[codigo] = nivel.title()
    return casos


@st.cache_data(show_spinner=False, max_entries=4)
def cargar_casos_v9(ruta: str, version_archivo: str) -> tuple[pd.DataFrame, dict[str, int], date]:
    """Lee SOLO la tabla consolidada experimental V9; no reestima el IPW."""
    tabla = pd.read_csv(ruta, dtype={"Suministro": str, "Distrito": str}, encoding="utf-8-sig")
    requeridas = {"Prioridad", "Suministro", "Distrito", "Consumo actual",
                  "Consumo esperado", "Variación", "Acción"}
    if not requeridas.issubset(tabla.columns):
        raise ValueError("Faltan columnas de la tabla consolidada V9")
    if tabla["Suministro"].isna().any() or tabla["Suministro"].duplicated().any():
        raise ValueError("La tabla V9 contiene suministros vacíos o duplicados")
    if not tabla["Prioridad"].isin(NIVELES).all():
        raise ValueError("La tabla V9 contiene una prioridad no reconocida")
    def numero(serie):
        return pd.to_numeric(serie, errors="raise")
    actual = numero(tabla["Consumo actual"])
    esperado = numero(tabla["Consumo esperado"])
    variacion = numero(tabla["Variación"].astype(str).str.replace("%", "", regex=False).str.strip())
    if (actual < 0).any() or (esperado <= 0).any():
        raise ValueError("V9 contiene consumos negativos o referencias no positivas")
    if ((actual / esperado - 1) * 100 - variacion).abs().max() > 0.15:
        raise ValueError("Las variaciones no concuerdan con los consumos V9")
    salida = pd.DataFrame({
        "prioridad": tabla["Prioridad"],
        "suministro": tabla["Suministro"],
        "distrito": tabla["Distrito"],
        "consumo_m3": actual,
        "consumo_esperado_m3": esperado,
        "variacion_pct": variacion,
    })
    if len(salida) != 29:
        raise ValueError(f"V9 contiene {len(salida)} candidatos en lugar de 29; revisar antes de presentar")
    conteos = {nivel: int((salida["prioridad"] == nivel).sum()) for nivel in NIVELES}
    periodo = date(2026, 10, 30)  # periodo V9: 24–30 oct 2026, NO fecha actual
    return salida, conteos, periodo


def casos_para_interfaz(df: DataFrame, huella: str):
    """Usa V9 si existe; si no, conserva la maqueta original sin mezclar universos."""
    if V9_TABLA.is_file():
        marca = V9_TABLA.stat()
        casos, conteos, periodo = cargar_casos_v9(str(V9_TABLA), f"{marca.st_mtime_ns}:{marca.st_size}")
        return casos, conteos, periodo, True
    casos, conteos, periodo = consultar_casos(df, huella)
    return casos, conteos, periodo, False


@st.cache_data(show_spinner=False, max_entries=4)
def consultar_casos(_df: DataFrame, huella: str) -> tuple[pd.DataFrame, dict[str, int], date | None]:
    ultimo = _df.agg(F.max("periodo")).first()[0]
    if ultimo is None:
        return pd.DataFrame(), {n: 0 for n in NIVELES}, None
    actual = _df.filter(F.col("periodo") == ultimo)

    fijos = _casos_fijos()
    if fijos:  # modo pitch: prioridad asignada a mano
        mapa = F.create_map(*[F.lit(x) for par in fijos.items() for x in par])
        actual = (actual.filter(F.col("suministro").isin(list(fijos)))
                  .withColumn("prioridad", mapa[F.col("suministro")]))
    else:      # modo automático: según la magnitud de la variación mensual
        magnitud = F.abs(F.col("variacion_pct"))
        actual = (actual.withColumn(
            "prioridad",
            F.when(magnitud >= UMBRAL_ALTA, "Alta")
             .when(magnitud >= UMBRAL_MEDIA, "Media")
             .when(magnitud >= UMBRAL_BAJA, "Baja"))
            .filter(F.col("prioridad").isNotNull()))

    orden = (F.when(F.col("prioridad") == "Alta", 1)
             .when(F.col("prioridad") == "Media", 2).otherwise(3))
    # Conteo por nivel y top de casos en una sola pasada (ventana sobre el total).
    tabla = (
        actual.withColumn("n_nivel", F.count("*").over(Window.partitionBy("prioridad")))
        .withColumn("orden", orden)
        .orderBy("orden", F.abs(F.col("variacion_pct")).desc_nulls_last(), "suministro")
    )
    conteos_pdf = tabla.select("prioridad", "n_nivel").distinct().toPandas()
    conteos = {n: 0 for n in NIVELES}
    conteos.update(dict(zip(conteos_pdf["prioridad"], conteos_pdf["n_nivel"].astype(int))))
    top = (tabla.limit(MAX_CASOS)
           .select("prioridad", "suministro", "distrito", "consumo_m3", "referencia_m3", "variacion_pct")
           .toPandas())
    return top.rename(columns={"referencia_m3": "consumo_esperado_m3"}), conteos, ultimo


# -----------------------------------------------------------------------------
# Gráfico (igual que la maqueta, con meses dinámicos)
# -----------------------------------------------------------------------------
def etiqueta_mes(periodo: date) -> str:
    return f"{MESES_ES[periodo.month - 1]} {periodo.year % 100:02d}"


def escala_vertical(valores: list[float], referencia: float | None) -> tuple[float, float]:
    """Límites y marcas redondas del eje Y, siempre empezando en cero."""
    validos = [float(v) for v in valores if pd.notna(v)]
    if referencia is not None and pd.notna(referencia):
        validos.append(float(referencia))
    maximo = max(validos, default=0.0)
    if maximo <= 0:
        return 1.0, 0.25
    preliminar = maximo / 4.0
    orden = 10 ** math.floor(math.log10(preliminar))
    paso = next((v * orden for v in [1, 2, 2.5, 5, 10] if v * orden >= preliminar), 10 * orden)
    techo = max(paso * 4, math.ceil(maximo / paso) * paso)
    return float(techo), float(paso)


def grafico_consumo(meses: list[str], valores: list[float], promedio: float | None) -> go.Figure:
    techo, paso = escala_vertical(valores, promedio)
    figura = go.Figure()
    figura.add_trace(go.Scatter(
        x=meses, y=valores, mode="lines+markers", name="Consumo registrado",
        line=dict(color="#7350BF", width=3.2),
        marker=dict(size=5.5, color="#7350BF"),
        hovertemplate="%{x}<br>%{y:.2f} m³<extra></extra>",
        connectgaps=False,
    ))
    if promedio is not None and pd.notna(promedio):
        figura.add_trace(go.Scatter(
            x=meses, y=[promedio] * len(meses), mode="lines",
            name=f"Promedio mensual {ANIO_BASE}",
            line=dict(color="#B7A6CF", width=2.1, dash="dash"),
            hovertemplate=f"Promedio {ANIO_BASE}: %{{y:.2f}} m³<extra></extra>",
        ))
    figura.update_layout(
        height=265,
        margin=dict(l=6, r=8, t=9, b=5),
        paper_bgcolor="#FFFFFF", plot_bgcolor="#FFFFFF",
        font=dict(family="Arial, sans-serif", size=12, color="#4B446B"),
        hovermode="x unified",
        legend=dict(orientation="h", x=0, y=1.15, xanchor="left", yanchor="top",
                    font=dict(size=12), bgcolor="rgba(255,255,255,0)"),
        showlegend=True,
        uirevision="constante",  # el refresco automático no reinicia el hover/zoom
    )
    figura.update_xaxes(
        type="category", categoryorder="array", categoryarray=meses,
        tickangle=-38, tickfont=dict(size=10.5),
        showgrid=False, zeroline=False, showline=False, fixedrange=True,
    )
    figura.update_yaxes(
        title_text="Consumo (m³)", range=[0, techo], dtick=paso, tick0=0,
        gridcolor="#EBE7F2", zeroline=False, fixedrange=True,
        title_font=dict(size=12), tickfont=dict(size=11),
    )
    return figura


def formato_m3(valor) -> str:
    if valor is None or pd.isna(valor):
        return "Sin dato"
    valor = float(valor)
    return f"{valor:,.0f} m³" if valor.is_integer() else f"{valor:,.2f} m³"


def formato_variacion(valor) -> str:
    return "N/D" if valor is None or pd.isna(valor) else f"{float(valor):+,.1f} %"


def esc(valor) -> str:
    return "—" if valor is None or pd.isna(valor) else html.escape(str(valor))


# -----------------------------------------------------------------------------
# Estilos y barra lateral (no cambian con los datos)
# -----------------------------------------------------------------------------
st.markdown(f"<style>{(BASE / 'estilos.css').read_text(encoding='utf-8')}</style>",
            unsafe_allow_html=True)

# Menú con enlaces reales; el aspecto visual existente se mantiene.
vista = st.query_params.get("vista", "tablero")
if vista not in ("tablero", "consumos", "casos", "reportes"):
    vista = "tablero"

with st.sidebar:
    st.markdown(f"""
<div class="gu-side-brand">
    <b>💧 WARMIYAKU</b>
    <span>Clientes especiales · Sedapal</span>
</div>
<div class="gu-side-sep"></div>
<div class="gu-nav">
    <div class="{'active' if vista == 'tablero' else ''}"><a style="color:inherit;text-decoration:none;display:block" href="?vista=tablero">▣ &nbsp;Tablero</a></div>
    <div class="{'active' if vista == 'casos' else ''}"><a style="color:inherit;text-decoration:none;display:block" href="?vista=casos">▤ &nbsp;Casos</a></div>
    <div class="{'active' if vista == 'consumos' else ''}"><a style="color:inherit;text-decoration:none;display:block" href="?vista=consumos">◷ &nbsp;Consumos</a></div>
    <div class="{'active' if vista == 'reportes' else ''}"><a style="color:inherit;text-decoration:none;display:block" href="?vista=reportes">▥ &nbsp;Reportes</a></div>
</div>
<div class="gu-side-sep"></div>
<div class="gu-nav">
    <div>⚙️ &nbsp;Configuración</div>
</div>
<div class="gu-side-foot">
    Datos en Spark · fuente: {html.escape(FUENTE)} · refresco {REFRESCO_SEG} s
</div>
""", unsafe_allow_html=True)


# Primera carga: si falla aquí no hay nada que mostrar.
try:
    with st.spinner("Cargando datos en Spark…"):
        instantanea()
except Exception as exc:
    st.error(f"No se pudieron cargar los datos: {exc}")
    if FUENTE == "excel":
        st.info("Coloca DS01.xlsx y DS02.xlsx junto al archivo app.py y recarga la página.")
    st.stop()


# -----------------------------------------------------------------------------
# Tablero: se vuelve a ejecutar solo cada REFRESCO_SEG segundos (sin recargar la página)
# -----------------------------------------------------------------------------
@st.fragment(run_every=REFRESCO_SEG)
def tablero() -> None:
    st.markdown(
        '<div class="gu-head">💧 WARMIYAKU | ANÁLISIS DE CONSUMO DE CLIENTES ESPECIALES DE SEDAPAL</div>',
        unsafe_allow_html=True,
    )
    st.markdown('<div class="gu-board-title">TABLERO DE CASOS DE CONSUMO INUSUAL</div>',
                unsafe_allow_html=True)
    estado = instantanea()
    df, huella = estado.df, estado.huella
    ficha, periodos = consultar_catalogo(df, huella)
    casos_completos, conteos, ultimo, modo_v9 = casos_para_interfaz(df, huella)
    casos = casos_completos.head(MAX_CASOS)
    codigos = ficha.index.tolist()

    # Selección del suministro (URL -> selector), igual que la maqueta.
    predeterminado = SUMINISTRO_INICIAL if SUMINISTRO_INICIAL in codigos else codigos[0]
    parametro = st.query_params.get("suministro", predeterminado)
    if parametro not in codigos:
        parametro = predeterminado
    if st.session_state.get("ultimo_parametro") != parametro:
        st.session_state["suministro_widget"] = parametro
        st.session_state["ultimo_parametro"] = parametro
    if st.session_state.get("suministro_widget") not in codigos:
        st.session_state["suministro_widget"] = parametro

    # Indicador visual de actualización retirado; el refresco de datos continúa activo.
    if estado.error:
        st.warning(f"La última lectura falló; se muestran los datos anteriores. ({estado.error})")

    tarjetas = [("Casos priorizados", sum(conteos.values()), "blue"),
                ("Prioridad alta", conteos["Alta"], "green"),
                ("Prioridad media", conteos["Media"], "blue"),
                ("Prioridad baja", conteos["Baja"], "green")]
    st.markdown(
        '<div class="gu-cards">' + "".join(
            f'<div class="gu-card gu-card-{color}"><div class="gu-card-label">{etiqueta}</div>'
            f'<div class="gu-card-val">{valor}</div></div>'
            for etiqueta, valor, color in tarjetas
        ) + "</div>",
        unsafe_allow_html=True,
    )

    st.markdown(
        '<div class="gu-section">Consumo por periodo</div>'
        '<div class="gu-section-spacer" aria-hidden="true"></div>',
        unsafe_allow_html=True,
    )
    col_grafico, col_derecha = st.columns([3.55, 1.0], gap="small")

    with col_grafico:
        suministro = st.selectbox("Suministro", codigos, label_visibility="collapsed",
                                  key="suministro_widget")
        if st.query_params.get("suministro") != suministro:
            st.query_params["suministro"] = suministro
            st.session_state["ultimo_parametro"] = suministro
        dato = ficha.loc[suministro]
        serie = consultar_serie(df, huella, suministro).reindex(periodos)  # meses sin dato -> hueco
        valores = [None if pd.isna(v) else float(v) for v in serie.tolist()]
        promedio = None if pd.isna(dato["promedio_base"]) else float(dato["promedio_base"])
        figura = grafico_consumo([etiqueta_mes(p) for p in periodos], valores, promedio)
        st.plotly_chart(figura, use_container_width=True, config={"displayModeBar": False},
                        key="grafico_consumo")

    with col_derecha:
        st.markdown(
            '<div class="gu-supply"><h4>Suministro seleccionado</h4>'
            f'<p><b>{esc(suministro)}</b></p>'
            f'<p>{esc(dato["distrito"])}</p>'
            f'<p>Medidor: {esc(dato["medidor"])}</p>'
            f'<p>Tarifa: {esc(dato["tarifa"])}</p></div>',
            unsafe_allow_html=True,
        )
        st.markdown("""
<div class="gu-vars"><h4>Variables consideradas</h4>
 <div><span>◇</span> Volumen de consumo (m³)</div>
 <div><span>▤</span> Impacto económico (S/)</div>
 <div><span>↗</span> Desviación del consumo (%)</div>
 <div><span>◷</span> Datos históricos (2025–2026)</div>
</div>
""", unsafe_allow_html=True)

    st.markdown('<div class="gu-section">Casos a revisar por prioridad</div>',
                unsafe_allow_html=True)
    if modo_v9:
        st.caption("IPW experimental DS05 · 24–30 oct 2026 · m³ de intervalos observados comparables (no semana completa). El gráfico superior usa la fuente de demostración y no representa estos casos.")
    else:
        st.caption("Vista de demostración: prioridades según variación; no corresponden al IPW V9.")
    filas_html = []
    for caso in casos.itertuples(index=False):
        clase = caso.prioridad.lower()
        link = "?vista=casos&suministro=" + quote(caso.suministro, safe="")
        filas_html.append(
            "<tr>"
            f'<td><span class="gu-pill gu-pill-{clase}">{caso.prioridad}</span></td>'
            f"<td><strong>{esc(caso.suministro)}</strong></td>"
            f"<td>{esc(caso.distrito)}</td>"
            f"<td>{html.escape(formato_m3(caso.consumo_m3))}</td>"
            f"<td>{html.escape(formato_m3(caso.consumo_esperado_m3))}</td>"
            f'<td><span class="gu-v-{clase}">{html.escape(formato_variacion(caso.variacion_pct))}</span></td>'
            f'<td><a class="gu-action" href="{link}" target="_self">Revisar</a></td>'
            "</tr>"
        )
    if not filas_html:
        filas_html.append('<tr><td colspan="7">Sin casos que superen los umbrales en el último periodo.</td></tr>')

    st.markdown(
        '<div class="gu-table-wrap"><table class="gu-table">'
        '<colgroup><col style="width:12%"><col style="width:17%">'
        '<col style="width:19%"><col style="width:15%">'
        '<col style="width:16%"><col style="width:11%">'
        '<col style="width:10%"></colgroup>'
        "<thead><tr><th>Prioridad</th><th>Suministro</th><th>Distrito</th>"
        "<th>Consumo actual</th><th>Consumo esperado</th><th>Variación</th><th>Acción</th></tr></thead>"
        "<tbody>" + "".join(filas_html) + "</tbody></table></div>",
        unsafe_allow_html=True,
    )


if vista == "casos":
    estado = instantanea()
    lista, _, ultimo, modo_v9 = casos_para_interfaz(estado.df, estado.huella)
    if modo_v9:
        st.caption("Resultados IPW V9 experimentales · 24–30 oct 2026; solo el especialista confirma causas.")
    preparar_bd_prueba(BASE / "decisiones_warmiyaku.sqlite3", BASE / "decisiones_warmiyaku_CASOS_PRUEBA.sqlite3")
    pantalla_casos(lista, str(ultimo) if ultimo else "sin-periodo", BASE / "decisiones_warmiyaku_CASOS_PRUEBA.sqlite3", st.query_params.get("suministro", ""))
elif vista == "reportes":
    estado = instantanea()
    ficha, _ = consultar_catalogo(estado.df, estado.huella)
    pantalla_reportes(
        obtener_spark(), ARCHIVO_HORARIO if FUENTE == "horario_csv" else "",
        TIPO_LECTURA, ANIO_BASE, ficha, BASE / "decisiones_warmiyaku.sqlite3",
        st.query_params.get("suministro", SUMINISTRO_INICIAL),
    )
elif vista == "consumos":
    estado = instantanea()
    ficha, _ = consultar_catalogo(estado.df, estado.huella)
    suministro_param = st.query_params.get("suministro", SUMINISTRO_INICIAL)
    if FUENTE == "horario_csv":
        # Marca de modificación: invalida el detalle cuando se sustituye el CSV.
        ruta = Path(ARCHIVO_HORARIO)
        version = f"{ruta.stat().st_mtime_ns}:{ruta.stat().st_size}" if ruta.exists() else "sin-archivo"
        pantalla_consumos(obtener_spark(), ARCHIVO_HORARIO, TIPO_LECTURA,
                          ANIO_BASE, ficha, version, suministro_param)
    else:
        st.info("El módulo Consumos detallado requiere una fuente horaria (horario_csv).")
else:
    tablero()
