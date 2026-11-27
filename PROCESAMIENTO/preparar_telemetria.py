"""WARMIYAKU | Paso 1: lectura y preparación de DS05 con PySpark.

Ejecutar desde la carpeta principal de Warmiyacu:
    python PROCESAMIENTO/preparar_telemetria.py

NO modifica los datos de origen ni la interfaz.
"""
from pathlib import Path
import sys

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


# Ubicación automática: Warmiyacu/PROCESAMIENTO/preparar_telemetria.py
RAIZ = Path(__file__).resolve().parent.parent
ORIGINALES = RAIZ / "DATOS" / "originales"
SALIDA = RAIZ / "DATOS" / "procesados" / "ds05_intervalos"


def localizar_ds05():
    # Admite variantes de mayúsculas en el nombre del archivo.
    if not ORIGINALES.is_dir():
        raise FileNotFoundError(
            f"No existe la carpeta: {ORIGINALES}\n"
            "Crea DATOS/originales dentro de Warmiyacu y copia allí DS05."
        )
    archivos = [p for p in ORIGINALES.iterdir()
                if p.is_file() and p.name.lower() == "ds05_lecturas_telemetria.csv"]
    if not archivos:
        raise FileNotFoundError(
            f"No se encontró ds05_lecturas_telemetria.csv en: {ORIGINALES}\n"
            "Comprueba el nombre y que sea un archivo CSV, no una carpeta."
        )
    return archivos[0]


def main():
    archivo = localizar_ds05()
    SALIDA.parent.mkdir(parents=True, exist_ok=True)

    print("\n========== WARMIYAKU | PREPARACIÓN DS05 ==========", flush=True)
    print(f"Origen: {archivo}", flush=True)
    print("El archivo original NO será modificado.", flush=True)

    spark = (SparkSession.builder
             .appName("WARMIYAKU_Preparar_DS05")
             .master("local[*]")
             .config("spark.sql.session.timeZone", "America/Lima")
             .config("spark.sql.shuffle.partitions", "8")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    try:
        entrada = (spark.read.option("header", "true")
                   .option("sep", ",")
                   .option("encoding", "UTF-8")
                   .csv(str(archivo)))
        requeridas = {"suministro", "id_medidor", "gateway", "lectura_m3", "fecha_hora"}
        faltantes = requeridas - set(entrada.columns)
        if faltantes:
            raise ValueError("Columnas faltantes en DS05: " + ", ".join(sorted(faltantes)))

        datos = (entrada
                 .withColumn("suministro", F.trim(F.col("suministro")))
                 .withColumn("id_medidor", F.trim(F.col("id_medidor")))
                 .withColumn("lectura_acumulada_m3", F.col("lectura_m3").cast("double"))
                 .withColumn("fecha_lectura", F.to_timestamp("fecha_hora", "yyyy-MM-dd HH:mm:ss"))
                 .drop("lectura_m3", "fecha_hora"))

        # Se conservan solo lecturas con clave, fecha y contador válidos;
        # los datos originales permanecen disponibles para auditoría.
        valido = (F.col("suministro").isNotNull() & (F.col("suministro") != "") &
                  F.col("id_medidor").isNotNull() & (F.col("id_medidor") != "") &
                  F.col("lectura_acumulada_m3").isNotNull() &
                  F.col("fecha_lectura").isNotNull())
        datos = datos.withColumn("registro_valido", valido)
        buenos = datos.filter(F.col("registro_valido"))

        # La misma hora y el mismo medidor no deberían producir dos lecturas
        # distintas. Se marca el conflicto y se conserva una sola fila por hora.
        por_marca = Window.partitionBy("suministro", "id_medidor", "fecha_lectura")
        seleccionar = (Window.partitionBy("suministro", "id_medidor", "fecha_lectura")
                       .orderBy(F.col("lectura_acumulada_m3"), F.col("gateway")))
        buenos = (buenos
                  .withColumn("registros_misma_fecha", F.count("*").over(por_marca))
                  .withColumn("lectura_min_marca", F.min("lectura_acumulada_m3").over(por_marca))
                  .withColumn("lectura_max_marca", F.max("lectura_acumulada_m3").over(por_marca))
                  .withColumn("conflicto_misma_fecha", F.col("lectura_min_marca") != F.col("lectura_max_marca"))
                  .withColumn("fila_marca", F.row_number().over(seleccionar))
                  .filter(F.col("fila_marca") == 1)
                  .drop("fila_marca", "lectura_min_marca", "lectura_max_marca"))

        orden = Window.partitionBy("suministro", "id_medidor").orderBy("fecha_lectura")
        intervalos = (buenos
                      .withColumn("fecha_anterior", F.lag("fecha_lectura").over(orden))
                      .withColumn("lectura_anterior_m3", F.lag("lectura_acumulada_m3").over(orden))
                      .withColumn("conflicto_anterior", F.lag("conflicto_misma_fecha", 1, False).over(orden))
                      .withColumn("horas_intervalo", F.round(
                          (F.col("fecha_lectura").cast("long") - F.col("fecha_anterior").cast("long")) / 3600.0, 3))
                      .withColumn("diferencia_m3", F.round(
                          F.col("lectura_acumulada_m3") - F.col("lectura_anterior_m3"), 5)))

        # Las disminuciones, duplicados en conflicto e intervalos amplios
        # se marcan para revisión. NO se imputan consumos faltantes.
        intervalos = (intervalos.withColumn(
            "estado_intervalo",
            F.when(F.col("fecha_anterior").isNull(), "PRIMERA_LECTURA")
             .when(F.col("conflicto_misma_fecha") | F.col("conflicto_anterior"), "CONFLICTO_DUPLICADO")
             .when(F.col("diferencia_m3") < 0, "RETROCESO_CONTADOR")
             .when(F.col("horas_intervalo") > 4, "INTERVALO_PROLONGADO")
             .otherwise("VALIDO"))
            .withColumn("consumo_intervalo_m3",
                        F.when(F.col("estado_intervalo") == "VALIDO", F.col("diferencia_m3")))
            .withColumn("fecha_dia", F.to_date("fecha_lectura")))

        # La salida es una carpeta Parquet (varios archivos), no un CSV único.
        # Spark sobrescribe solo esta salida procesada, NUNCA la base original.
        (intervalos.write.mode("overwrite").parquet(str(SALIDA)))

        conteo = entrada.count()
        validos = datos.filter(F.col("registro_valido")).count()
        print(f"\nFilas DS05 originales: {conteo:,}", flush=True)
        print(f"Filas con datos básicos válidos: {validos:,}", flush=True)
        print(f"Suministros distintos: {buenos.select('suministro').distinct().count():,}", flush=True)
        print("\nEstados de los intervalos:", flush=True)
        for fila in intervalos.groupBy("estado_intervalo").count().orderBy("estado_intervalo").collect():
            print(f"  {fila['estado_intervalo']}: {fila['count']:,}", flush=True)
        print(f"\nDATOS PROCESADOS GUARDADOS EN:\n{SALIDA}", flush=True)
        print("\n¡Preparación DS05 finalizada!", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"\nERROR AL PREPARAR DS05: {exc}", file=sys.stderr, flush=True)
        raise
