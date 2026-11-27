"""WARMIYAKU | Integra alarmas simuladas DS07 sin duplicar lecturas DS05.

Ejecucion desde la carpeta principal Warmiyacu:
    python PROCESAMIENTO/integrar_alarmas_ds07.py

Entradas: DATOS/originales/ds07_alarmas_simuladas.csv,
          DATOS/originales/ds06_maestro_telemetria.csv,
          DATOS/procesados/ds05_ds06_integrados/ (solo para verificar cobertura).
Salidas:  DATOS/procesados/ds07_alarmas_enriquecidas/
          DATOS/procesados/ds07_resumen_suministro_mes/
          DATOS/validacion/resumen_integracion_ds07.csv

No modifica los archivos originales, los Parquet DS05/DS06 ni la interfaz.
"""
from pathlib import Path
import csv
import sys
from pyspark.sql import SparkSession, functions as F

RAIZ = Path(__file__).resolve().parent.parent
ORIG = RAIZ / 'DATOS' / 'originales'
PROC = RAIZ / 'DATOS' / 'procesados'
VAL = RAIZ / 'DATOS' / 'validacion'
DS07 = ORIG / 'ds07_alarmas_simuladas.csv'
DS06 = ORIG / 'ds06_maestro_telemetria.csv'
DS05_JOIN = PROC / 'ds05_ds06_integrados'
OUT_ALARMAS = PROC / 'ds07_alarmas_enriquecidas'
OUT_MENSUAL = PROC / 'ds07_resumen_suministro_mes'
OUT_REPORTE = VAL / 'resumen_integracion_ds07.csv'


def revisar_columnas(df, obligatorias, nombre):
    faltan = set(obligatorias) - set(df.columns)
    if faltan:
        raise ValueError(f'{nombre}: faltan columnas {sorted(faltan)}')


def escribir_reporte(metr):
    VAL.mkdir(parents=True, exist_ok=True)
    with OUT_REPORTE.open('w', newline='', encoding='utf-8-sig') as f:
        w = csv.writer(f)
        w.writerow(['indicador', 'cantidad'])
        w.writerows(metr.items())


def main():
    for ruta in (DS07, DS06, DS05_JOIN):
        if not ruta.exists():
            raise FileNotFoundError(f'No encuentro: {ruta}')
    print('\n=== WARMIYAKU | INTEGRACION DS07 (ALARMAS SIMULADAS) ===', flush=True)
    print('Las bases originales y el procesamiento DS05/DS06 no se modificaran.', flush=True)

    spark = (SparkSession.builder.master('local[*]')
             .appName('WARMIYAKU_Integrar_DS07')
             .config('spark.sql.session.timeZone', 'America/Lima')
             .config('spark.sql.shuffle.partitions', '8')
             .getOrCreate())
    spark.sparkContext.setLogLevel('ERROR')
    try:
        a = spark.read.option('header', True).option('encoding', 'UTF-8').csv(str(DS07))
        m = spark.read.option('header', True).option('encoding', 'UTF-8').csv(str(DS06))
        revisar_columnas(a, ['id_alarma', 'suministro', 'id_medidor', 'tipo_alarma',
                             'severidad', 'fecha_hora_alarma', 'canal_reporte', 'estado'], 'DS07')
        revisar_columnas(m, ['suministro', 'id_medidor', 'cod_tarifa', 'distrito'], 'DS06')
        for clave in ('suministro', 'id_medidor'):
            a = a.withColumn(clave, F.trim(F.col(clave)))
            m = m.withColumn(clave, F.trim(F.col(clave)))
        a = (a.withColumn('id_alarma', F.trim('id_alarma'))
             .withColumn('tipo_alarma', F.lower(F.trim('tipo_alarma')))
             .withColumn('severidad', F.lower(F.trim('severidad')))
             .withColumn('estado', F.lower(F.trim('estado')))
             .withColumn('fecha_alarma_ts', F.to_timestamp('fecha_hora_alarma', 'yyyy-MM-dd HH:mm')))
        total_original = a.count()
        if a.filter(F.col('id_alarma').isNull() | (F.col('id_alarma') == '')).limit(1).count():
            raise ValueError('Hay alarmas sin id_alarma; revisar DS07 antes de continuar.')
        alarmas_id_duplicado = (a.groupBy('id_alarma').count().filter('count > 1').count())
        if alarmas_id_duplicado:
            raise ValueError(f'Hay {alarmas_id_duplicado} identificadores de alarma duplicados.')
        pares_maestro_duplicados = (m.groupBy('suministro', 'id_medidor').count()
                                   .filter('count > 1').count())
        if pares_maestro_duplicados:
            raise ValueError(f'DS06 tiene {pares_maestro_duplicados} pares duplicados; se cancela el cruce.')

        m = m.select('suministro', 'id_medidor', 'cod_tarifa', 'distrito', 'categoria_tarifaria')
        m = m.withColumn('cod_tarifa', F.upper(F.trim('cod_tarifa')))
        # Lista de suministros que tienen lecturas: una fila por par, NO una por lectura.
        telemetria = (spark.read.parquet(str(DS05_JOIN))
                      .select('suministro', 'id_medidor').distinct()
                      .withColumn('tiene_lecturas_ds05', F.lit(True)))
        alarmas = a.join(F.broadcast(m), ['suministro', 'id_medidor'], 'left')
        alarmas = alarmas.join(F.broadcast(telemetria), ['suministro', 'id_medidor'], 'left')
        alarmas = (alarmas
                   .withColumn('coincide_ds06', F.col('distrito').isNotNull())
                   .withColumn('tiene_lecturas_ds05',
                               F.coalesce('tiene_lecturas_ds05', F.lit(False)))
                   .withColumn('categoria_objetivo', F.col('cod_tarifa').isin('T03', 'T04', 'T05'))
                   .withColumn('mes_alarma', F.date_format('fecha_alarma_ts', 'yyyy-MM'))
                   .withColumn('origen_alarma', F.lit('SIMULADA_DS07')))

        total_cruzado = alarmas.count()
        if total_cruzado != total_original:
            raise ValueError(f'El cruce multiplicó o perdió filas: {total_original} -> {total_cruzado}.')

        # Resumen UNA fila por suministro, medidor y mes; evita multiplicar lecturas.
        agrupadas = (alarmas.groupBy('suministro', 'id_medidor', 'mes_alarma')
                     .agg(F.count('*').alias('numero_alarmas_simuladas'),
                          F.sum(F.when(F.col('estado') == 'abierta', 1).otherwise(0)).alias('alarmas_abiertas'),
                          F.sum(F.when(F.col('severidad') == 'alta', 1).otherwise(0)).alias('alarmas_alta_severidad'),
                          F.sum(F.when(F.col('tipo_alarma') == 'posible_fuga_despues_medidor', 1).otherwise(0)).alias('alarmas_posible_fuga'),
                          F.sum(F.when(F.col('tipo_alarma') == 'incremento_caudal', 1).otherwise(0)).alias('alarmas_incremento_caudal'),
                          F.sum(F.when(F.col('tipo_alarma') == 'ausencia_registros', 1).otherwise(0)).alias('alarmas_ausencia_registros'),
                          F.min('fecha_alarma_ts').alias('primera_alarma'),
                          F.max('fecha_alarma_ts').alias('ultima_alarma'))
                     .withColumn('origen_alarma', F.lit('SIMULADA_DS07')))

        metr = {
            'filas_ds07_originales': total_original,
            'filas_despues_cruce': total_cruzado,
            'ids_alarma_duplicados': alarmas_id_duplicado,
            'pares_duplicados_ds06': pares_maestro_duplicados,
            'alarmas_sin_coincidencia_ds06': alarmas.filter(~F.col('coincide_ds06')).count(),
            'alarmas_sin_lecturas_ds05': alarmas.filter(~F.col('tiene_lecturas_ds05')).count(),
            'suministros_ds07_distintos': alarmas.select('suministro').distinct().count(),
            'suministros_ds07_sin_lecturas_ds05': (alarmas.filter(~F.col('tiene_lecturas_ds05'))
                                                    .select('suministro').distinct().count()),
            'alarmas_t03_t04_t05': alarmas.filter(F.col('categoria_objetivo')).count(),
            'alarmas_con_fecha_invalida': alarmas.filter(F.col('fecha_alarma_ts').isNull()).count(),
            'alarmas_abiertas': alarmas.filter(F.col('estado') == 'abierta').count(),
            'alarmas_cerradas': alarmas.filter(F.col('estado') == 'cerrada').count(),
            'filas_resumen_suministro_mes': agrupadas.count(),
        }
        print('\nRESULTADOS:', flush=True)
        for k, v in metr.items():
            print(f'  {k}: {v:,}', flush=True)
        print('\nTIPOS DE ALARMA (simulados):', flush=True)
        for r in alarmas.groupBy('tipo_alarma').count().orderBy(F.desc('count')).collect():
            print(f"  {r['tipo_alarma']}: {r['count']:,}", flush=True)
        if metr['alarmas_con_fecha_invalida']:
            print('AVISO: hay fechas invalidas; esas alarmas no se agrupan por mes.', flush=True)
        PROC.mkdir(parents=True, exist_ok=True)
        alarmas.write.mode('overwrite').parquet(str(OUT_ALARMAS))
        agrupadas.write.mode('overwrite').parquet(str(OUT_MENSUAL))
        escribir_reporte(metr)
        print(f'\nAlarmas enriquecidas: {OUT_ALARMAS}', flush=True)
        print(f'Resumen mensual:      {OUT_MENSUAL}', flush=True)
        print(f'Informe de control:  {OUT_REPORTE}', flush=True)
        print('\nINTEGRACION DS07 FINALIZADA.', flush=True)
        print('Las alarmas son SIMULADAS: no equivalen a fugas confirmadas.', flush=True)
    finally:
        spark.stop()


if __name__ == '__main__':
    try:
        main()
    except Exception as ex:
        print(f'\nERROR AL INTEGRAR DS07: {ex}', file=sys.stderr, flush=True)
        raise
