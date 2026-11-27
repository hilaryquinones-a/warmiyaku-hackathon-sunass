"""Adaptador PySpark para lecturas horarias (intervalos o acumulados).

No infiere automáticamente el significado de las lecturas: se configura
WARMIYAKU_TIPO_LECTURA=intervalo|acumulada.
El archivo de entrada solo contiene observaciones y atributos del medidor.
Los patrones esperados y las desviaciones se calculan en PySpark.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

CAMPOS_BASE = {"suministro", "fecha_hora", "distrito", "medidor", "tarifa"}
CATEGORIAS_VALIDAS = ("T03", "T04", "T05")


def leer_horario(spark: SparkSession, ruta: str, tipo_lectura: str) -> DataFrame:
    if tipo_lectura not in ("intervalo", "acumulada"):
        raise ValueError("Configura WARMIYAKU_TIPO_LECTURA como 'intervalo' o 'acumulada'.")
    bruto = spark.read.option("header", True).option("mode", "FAILFAST").csv(ruta)
    columna_valor = "consumo_m3" if tipo_lectura == "intervalo" else "lectura_acumulada_m3"
    faltantes = (CAMPOS_BASE | {columna_valor}) - set(bruto.columns)
    if faltantes:
        raise ValueError(f"Faltan columnas en lecturas_horarias.csv: {sorted(faltantes)}")
    tipo = F.upper(F.trim(F.col("tarifa")))
    ts = F.to_timestamp("fecha_hora", "yyyy-MM-dd HH:mm:ss")
    valores = bruto.select(
        F.trim("suministro").alias("suministro"),
        F.trim("distrito").alias("distrito"),
        F.trim("medidor").alias("medidor"),
        tipo.alias("tarifa"),
        F.lit(None).cast("string").alias("tipo_medidor"),
        ts.alias("fecha_hora"),
        F.col(columna_valor).cast("double").alias("valor_m3"),
    )
    if valores.filter(
        F.col("fecha_hora").isNull() | F.col("valor_m3").isNull() |
        F.col("suministro").isNull() | (~F.col("tarifa").isin(*CATEGORIAS_VALIDAS))
    ).limit(1).count():
        raise ValueError("Existen fechas, volúmenes o categorías inválidos; revisar el CSV.")
    if valores.groupBy("suministro", "fecha_hora").count().filter("count > 1").limit(1).count():
        raise ValueError("Hay lecturas duplicadas para un mismo suministro y hora.")
    if tipo_lectura == "acumulada":
        w = Window.partitionBy("suministro").orderBy("fecha_hora")
        anterior = F.lag("valor_m3").over(w)
        hora_anterior = F.lag("fecha_hora").over(w)
        # Si faltan horas, no se asigna consumo al intervalo; tampoco se
        # interpreta como consumo un reinicio del contador del medidor.
        horas = (F.unix_timestamp("fecha_hora") - F.unix_timestamp(hora_anterior)) / 3600
        delta = F.col("valor_m3") - anterior
        valores = valores.withColumn(
            "consumo_m3",
            F.when((horas == 1) & (delta >= 0), delta)
        )
    else:
        valores = valores.withColumn(
            "consumo_m3", F.when(F.col("valor_m3") >= 0, F.col("valor_m3"))
        )
    return valores.drop("valor_m3")


def consumos_mensuales_con_patron(lecturas: DataFrame, anio_base: int) -> DataFrame:
    """Compara cada hora con el mismo mes/día-semana/hora del año base.

    El promedio del año base se aprende del histórico de cada suministro.
    Es una línea base sencilla de validación, no un diagnóstico de fugas.
    """
    x = (lecturas
         .withColumn("mes", F.month("fecha_hora"))
         .withColumn("dia_semana", F.dayofweek("fecha_hora"))
         .withColumn("hora", F.hour("fecha_hora"))
         .withColumn("periodo", F.trunc(F.to_date("fecha_hora"), "month")))
    base = (x.filter(F.year("fecha_hora") == anio_base)
            .groupBy("suministro", "mes", "dia_semana", "hora")
            .agg(F.avg("consumo_m3").alias("esperado_horario")))
    x = x.join(F.broadcast(base), ["suministro", "mes", "dia_semana", "hora"], "left")
    return (x.groupBy("suministro", "periodo")
            .agg(
                F.max_by("distrito", "fecha_hora").alias("distrito"),
                F.max_by("medidor", "fecha_hora").alias("medidor"),
                F.max_by("tarifa", "fecha_hora").alias("tarifa"),
                F.max_by("tipo_medidor", "fecha_hora").alias("tipo_medidor"),
                F.sum("consumo_m3").alias("consumo_m3"),
                F.sum("esperado_horario").alias("consumo_esperado_m3"),
                F.count("consumo_m3").alias("horas_validas"),
                F.count("esperado_horario").alias("horas_con_referencia"),
            )
            # No generar prioridades si no hay referencia histórica completa
            .withColumn("consumo_esperado_m3",
                        F.when(F.col("horas_con_referencia") == F.col("horas_validas"),
                               F.col("consumo_esperado_m3")))
            .drop("horas_validas", "horas_con_referencia"))
