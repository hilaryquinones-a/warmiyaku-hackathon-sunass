"""WARMIYAKU | Diagnóstico sin cambios de los intervalos DS05.

Desde la raíz del proyecto:
    python PROCESAMIENTO/validar_intervalos_ds05.py

Lee DATOS/procesados/ds05_intervalos y escribe un informe CSV en
DATOS/validacion/resumen_intervalos_ds05.csv.
No modifica los datos originales ni el parquet procesado.
"""
from pathlib import Path
import csv
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

RAIZ = Path(__file__).resolve().parent.parent
ORIGEN = RAIZ / "DATOS" / "procesados" / "ds05_intervalos"
DESTINO = RAIZ / "DATOS" / "validacion" / "resumen_intervalos_ds05.csv"


def main():
    if not ORIGEN.is_dir():
        raise FileNotFoundError(f"No se encontró la carpeta de resultados: {ORIGEN}")

    print("\n======= WARMIYAKU | VALIDACIÓN DE INTERVALOS DS05 =======", flush=True)
    print(f"Leyendo: {ORIGEN}", flush=True)
    spark = (SparkSession.builder.master("local[2]")
             .appName("WARMIYAKU_Validar_Intervalos_DS05")
             .config("spark.sql.session.timeZone", "America/Lima")
             .config("spark.sql.shuffle.partitions", "4")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    try:
        df = spark.read.parquet(str(ORIGEN))
        necesarias = {"estado_intervalo", "horas_intervalo", "diferencia_m3", "suministro"}
        faltantes = necesarias - set(df.columns)
        if faltantes:
            raise ValueError("Faltan columnas en Parquet: " + ", ".join(sorted(faltantes)))

        etiquetado = df.withColumn(
            "tramo_horas",
            F.when(F.col("horas_intervalo").isNull(), "SIN_ANTERIOR")
             .when(F.col("horas_intervalo") <= 0, "00_NO_POSITIVO")
             .when(F.col("horas_intervalo") <= 3.5, "01_HASTA_3_5H")
             .when(F.col("horas_intervalo") <= 4, "02_3_5_A_4H")
             .when(F.col("horas_intervalo") <= 6, "03_4_A_6H")
             .when(F.col("horas_intervalo") <= 9, "04_6_A_9H")
             .when(F.col("horas_intervalo") <= 12, "05_9_A_12H")
             .when(F.col("horas_intervalo") <= 24, "06_12_A_24H")
             .otherwise("07_MAS_24H")
        )

        conteo = etiquetado.groupBy("estado_intervalo", "tramo_horas").agg(
            F.count("*").alias("registros"),
            F.countDistinct("suministro").alias("suministros"),
            F.round(F.min("horas_intervalo"), 2).alias("horas_min"),
            F.round(F.max("horas_intervalo"), 2).alias("horas_max"),
            F.round(F.sum(F.when(F.col("diferencia_m3") >= 0, F.col("diferencia_m3"))), 2).alias("suma_diferencias_no_negativas_m3")
        ).orderBy("estado_intervalo", "tramo_horas").collect()

        DESTINO.parent.mkdir(parents=True, exist_ok=True)
        cabeceras = ["estado_intervalo", "tramo_horas", "registros", "suministros", "horas_min", "horas_max", "suma_diferencias_no_negativas_m3"]
        with DESTINO.open("w", newline="", encoding="utf-8-sig") as archivo:
            escritor = csv.writer(archivo)
            escritor.writerow(cabeceras)
            for fila in conteo:
                escritor.writerow([fila[c] for c in cabeceras])

        print("\nRESUMEN POR ESTADO Y DURACIÓN:", flush=True)
        for fila in conteo:
            print(f"  {fila['estado_intervalo']:<24} {fila['tramo_horas']:<17} registros: {fila['registros']:>9,}", flush=True)

        total = sum(f["registros"] for f in conteo)
        prolongados = sum(f["registros"] for f in conteo if f["estado_intervalo"] == "INTERVALO_PROLONGADO")
        print(f"\nTotal de registros: {total:,}", flush=True)
        print(f"Intervalos prolongados: {prolongados:,}", flush=True)
        print(f"Informe guardado en: {DESTINO}", flush=True)
        print("\nVALIDACIÓN DE INTERVALOS FINALIZADA.", flush=True)
        print("Nota: la suma de diferencias no negativas NO equivale a consumo validado ni facturación.", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"\nERROR DE VALIDACIÓN: {error}", file=sys.stderr, flush=True)
        raise
