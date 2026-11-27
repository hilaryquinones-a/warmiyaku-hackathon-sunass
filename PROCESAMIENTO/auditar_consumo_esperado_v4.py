"""WARMIYAKU IPW V4 — comparación NO destructiva de referencias históricas.

Lee el Parquet integrado DS05-DS06 T03–T05 y el resultado de V3.
NO modifica V1/V2/V3, bases originales, app.py, SQLite ni prioridades.
NO reemplaza automáticamente referencias históricas iguales a cero.

Métodos históricos sobre los mismos días elegibles (>=9h medidos):
 A) mediana de tasas diarias (V3)
 B) tasa ponderada = suma(m3) / suma(horas)
 C) tasa robusta: tasas diarias recortadas a percentiles 10–90, ponderadas
 D) mediana de días con tasa >0 (SOLO DIAGNOSTICA)

Se comparan primeras y últimas mitades de los 28 días históricos, sin usar
lecturas de la semana actual. Los consumos esperados se refieren únicamente
al tiempo observado mediante intervalos contenidos en la ventana actual.
"""
from pathlib import Path
import csv
import shutil

ROOT = Path(__file__).resolve().parent.parent
INPUT = ROOT / 'DATOS' / 'procesados' / 'ds05_ds06_t03_t04_t05'
V3 = ROOT / 'DATOS' / 'procesados' / 'ipw_v3_auditoria'
OUT_DIR = ROOT / 'DATOS' / 'validacion'
DETAIL_FILE = OUT_DIR / 'ipw_v4_detalle.csv'
SUMMARY_FILE = OUT_DIR / 'ipw_v4_resumen.csv'
TMP_FOLDER = OUT_DIR / '_ipw_v4_csv_temporal'

HIST_DAYS = 28
MAX_INTERVAL_H = 9.0
MIN_DAY_COVER_H = 9.0
MIN_REF_DAYS = 14
MIN_REF_H = 120.0
# Umbrales exploratorios: sólo etiquetas de sensibilidad, no validación clínica.
DIFF_METHOD_WARNING = 0.25
DIFF_HALF_WARNING = 0.50


def ratio_abs(a, b):
    """Diferencia relativa simétrica, null cuando ambos métodos dan cero."""
    if a is None or b is None:
        return None
    den = max(abs(a), abs(b))
    return None if den == 0 else abs(a-b) / den


def main():
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    for path in (INPUT, V3):
        if not path.is_dir():
            raise FileNotFoundError(f'No existe el Parquet requerido: {path}')
    spark = (SparkSession.builder.master('local[*]')
             .appName('WARMIYAKU_V4_auditoria_referencias')
             .config('spark.sql.session.timeZone', 'America/Lima')
             .config('spark.sql.shuffle.partitions', '8')
             .getOrCreate())
    spark.sparkContext.setLogLevel('ERROR')
    try:
        raw = spark.read.parquet(str(INPUT))
        v3 = spark.read.parquet(str(V3))
        needed_raw = {'suministro','id_medidor','fecha_lectura','fecha_anterior',
                      'horas_intervalo','diferencia_m3','estado_intervalo'}
        needed_v3 = {'suministro','id_medidor','periodo_inicio','periodo_fin',
                     'tasa_ref_m3h','consumo_actual_m3','horas_actuales_cubiertas',
                     'consumo_esperado_m3','motivo_diagnostico','prioridad',
                     'dias_hist_elegibles','horas_hist_elegibles',
                     'dias_hist_positivos','dias_hist_cero'}
        for name, df, cols in [('integrado',raw,needed_raw),('V3',v3,needed_v3)]:
            missing = cols - set(df.columns)
            if missing:
                raise ValueError(f'Columnas ausentes en {name}: {sorted(missing)}')
        keys = ['suministro','id_medidor']
        if v3.count() != 1453 or v3.select(*keys).distinct().count() != 1453:
            raise ValueError('V3 no contiene exactamente 1,453 medidores únicos; detener auditoría.')
        limits = v3.select('periodo_inicio','periodo_fin').distinct().collect()
        if len(limits) != 1:
            raise ValueError('V3 tiene más de un periodo de comparación.')
        start_date, end_date = limits[0]['periodo_inicio'], limits[0]['periodo_fin']
        # Las 28 fechas precedentes, idénticas a V3.
        hist_start = F.date_sub(F.lit(start_date.isoformat()), HIST_DAYS)
        hist_mid = F.date_add(hist_start, HIST_DAYS // 2)
        hist_start_ts = F.to_timestamp(F.concat(F.date_format(hist_start,'yyyy-MM-dd'),F.lit(' 00:00:00')))
        start_ts = F.to_timestamp(F.lit(start_date.isoformat() + ' 00:00:00'))
        raw = (raw.withColumn('fecha_lectura',F.col('fecha_lectura').cast('timestamp'))
               .withColumn('fecha_anterior',F.col('fecha_anterior').cast('timestamp'))
               .withColumn('horas_intervalo',F.col('horas_intervalo').cast('double'))
               .withColumn('diferencia_m3',F.col('diferencia_m3').cast('double')))
        hist = (raw.filter(F.col('estado_intervalo').isin('VALIDO','INTERVALO_PROLONGADO'))
                .filter((F.col('horas_intervalo') > 0) & (F.col('horas_intervalo') <= MAX_INTERVAL_H))
                .filter(F.col('diferencia_m3').isNotNull() & (F.col('diferencia_m3') >= 0))
                .filter((F.col('fecha_anterior') >= hist_start_ts) & (F.col('fecha_lectura') < start_ts)))
        days = (hist.withColumn('dia_fin',F.to_date('fecha_lectura'))
                .groupBy(*keys,'dia_fin')
                .agg(F.sum('horas_intervalo').alias('horas_dia'),
                     F.sum('diferencia_m3').alias('m3_dia'))
                .filter(F.col('horas_dia') >= MIN_DAY_COVER_H)
                .withColumn('tasa_dia',F.col('m3_dia')/F.col('horas_dia'))
                .withColumn('mitad',F.when(F.col('dia_fin') < hist_mid,'primera').otherwise('segunda')))
        q = (days.groupBy(*keys)
             .agg(F.expr('percentile_approx(tasa_dia, array(0.10, 0.90), 10000)').alias('cuantiles'))
             .withColumn('q10',F.col('cuantiles')[0])
             .withColumn('q90',F.col('cuantiles')[1])
             .drop('cuantiles'))
        d = days.join(q,keys,'left')
        d = d.withColumn('tasa_recortada', F.greatest(F.col('q10'), F.least(F.col('tasa_dia'),F.col('q90'))))
        agg = (d.groupBy(*keys)
               .agg(F.count('*').alias('v4_dias_hist'),
                    F.sum('horas_dia').alias('v4_horas_hist'),
                    F.sum('m3_dia').alias('v4_m3_hist'),
                    F.sum(F.when(F.col('m3_dia') > 0,1).otherwise(0)).alias('v4_dias_positivos'),
                    F.sum(F.when(F.col('m3_dia') == 0,1).otherwise(0)).alias('v4_dias_cero'),
                    F.sum(F.when(F.col('horas_dia') > 24.0001,1).otherwise(0)).alias('dias_fin_con_mas_de_24h'),
                    F.expr('percentile_approx(tasa_dia, 0.5, 10000)').alias('mediana_v4_m3h'),
                    F.expr('percentile_approx(IF(tasa_dia > 0, tasa_dia, NULL), 0.5, 10000)').alias('mediana_solo_positivos_diagnostico_m3h'),
                    (F.sum('m3_dia') / F.sum('horas_dia')).alias('tasa_ponderada_m3h'),
                    (F.sum(F.col('tasa_recortada')*F.col('horas_dia'))/F.sum('horas_dia')).alias('tasa_robusta_m3h'),
                    F.sum(F.when(F.col('mitad')=='primera',F.col('m3_dia')).otherwise(0)).alias('m3_primera_mitad'),
                    F.sum(F.when(F.col('mitad')=='primera',F.col('horas_dia')).otherwise(0)).alias('h_primera_mitad'),
                    F.sum(F.when(F.col('mitad')=='segunda',F.col('m3_dia')).otherwise(0)).alias('m3_segunda_mitad'),
                    F.sum(F.when(F.col('mitad')=='segunda',F.col('horas_dia')).otherwise(0)).alias('h_segunda_mitad'),
                    F.sum(F.when(F.col('mitad')=='primera',1).otherwise(0)).alias('dias_primera_mitad'),
                    F.sum(F.when(F.col('mitad')=='segunda',1).otherwise(0)).alias('dias_segunda_mitad'))
               .withColumn('tasa_primera_mitad_m3h',F.when(F.col('h_primera_mitad')>0,F.col('m3_primera_mitad')/F.col('h_primera_mitad')))
               .withColumn('tasa_segunda_mitad_m3h',F.when(F.col('h_segunda_mitad')>0,F.col('m3_segunda_mitad')/F.col('h_segunda_mitad'))))
        result = v3.join(agg, keys, 'left')
        # Confirmar que la auditoría replica exactamente los valores de V3.
        mismatches = result.filter(
            (F.col('mediana_v4_m3h').isNull() != F.col('tasa_ref_m3h').isNull()) |
            (F.col('mediana_v4_m3h').isNotNull() & F.col('tasa_ref_m3h').isNotNull() &
             (F.abs(F.col('mediana_v4_m3h') - F.col('tasa_ref_m3h')) > 1e-6)) |
            (F.coalesce(F.col('v4_dias_hist'),F.lit(0)) != F.col('dias_hist_elegibles'))
        ).count()
        if mismatches:
            raise ValueError(f'La referencia V4 difiere de V3 para {mismatches} suministros: no se exportan resultados.')
        def relative_diff(a,b):
            denom = F.greatest(F.abs(a),F.abs(b))
            return F.when(a.isNotNull() & b.isNotNull() & (denom > 0), F.abs(a-b)/denom)
        result = (result
                  .withColumn('fraccion_dias_cero_v4',F.when(F.col('v4_dias_hist')>0,F.col('v4_dias_cero')/F.col('v4_dias_hist')))
                  .withColumn('dif_mediana_ponderada_pct',relative_diff(F.col('tasa_ref_m3h'), F.col('tasa_ponderada_m3h'))*100)
                  .withColumn('dif_mediana_robusta_pct',relative_diff(F.col('tasa_ref_m3h'),F.col('tasa_robusta_m3h'))*100)
                  .withColumn('cambio_entre_mitades_pct',relative_diff(F.col('tasa_primera_mitad_m3h'),F.col('tasa_segunda_mitad_m3h'))*100)
                  .withColumn('esperado_ponderado_m3',F.when(F.col('horas_actuales_cubiertas').isNotNull(),F.col('horas_actuales_cubiertas')*F.col('tasa_ponderada_m3h')))
                  .withColumn('esperado_robusto_m3',F.when(F.col('horas_actuales_cubiertas').isNotNull(),F.col('horas_actuales_cubiertas')*F.col('tasa_robusta_m3h')))
                  .withColumn('esperado_positivos_solo_diagnostico_m3',F.when(F.col('horas_actuales_cubiertas').isNotNull(),F.col('horas_actuales_cubiertas')*F.col('mediana_solo_positivos_diagnostico_m3h')))
                  .withColumn('tipo_cero_v4',
                      F.when((F.col('tasa_ref_m3h')==0)&(F.col('v4_dias_positivos')==0),'HISTORIAL_TODO_CERO')
                       .when((F.col('tasa_ref_m3h')==0)&(F.col('v4_dias_positivos')>0),'MEDIANA_CERO_CON_POSITIVOS')
                       .otherwise('NO_MEDIANA_CERO'))
                  .withColumn('diagnostico_estabilidad_v4',
                       F.when((F.col('v4_dias_hist')<MIN_REF_DAYS) | (F.col('v4_horas_hist')<MIN_REF_H) | F.col('v4_dias_hist').isNull(), 'HISTORIAL_INSUFICIENTE')
                        .when(F.col('tipo_cero_v4')=='HISTORIAL_TODO_CERO','HISTORIAL_TODO_CERO')
                        .when(F.col('tipo_cero_v4')=='MEDIANA_CERO_CON_POSITIVOS','MEZCLA_CEROS_POSITIVOS_NO_SUSTITUIR')
                        .when((F.col('dias_primera_mitad')<5)|(F.col('dias_segunda_mitad')<5),'MITADES_SIN_COBERTURA_COMPARABLE')
                        .when((F.col('dif_mediana_ponderada_pct')>100*DIFF_METHOD_WARNING)|
                              (F.col('dif_mediana_robusta_pct')>100*DIFF_METHOD_WARNING), 'SENSIBLE_AL_METODO')
                        .when(F.col('cambio_entre_mitades_pct')>100*DIFF_HALF_WARNING,'CAMBIO_TEMPORAL_IMPORTANTE')
                        .otherwise('REFERENCIA_RELATIVAMENTE_ESTABLE'))
                  .withColumn('version_auditoria',F.lit('V4_EXPLORATORIA_SIN_CAMBIAR_IPW')))
        if result.count() != 1453 or result.select(*keys).distinct().count() != 1453:
            raise ValueError('Se alteró el universo de 1,453 suministros; no exportar.')
        # Genera CSV con nombre simple, no requiere comprimir carpeta Spark.
        OUT_DIR.mkdir(parents=True, exist_ok=True)
        if TMP_FOLDER.exists():
            shutil.rmtree(TMP_FOLDER)
        try:
            result.coalesce(1).write.mode('overwrite').option('header',True).csv(str(TMP_FOLDER))
            csv_parts = list(TMP_FOLDER.glob('part-*.csv'))
            if len(csv_parts) != 1:
                raise RuntimeError('Spark no generó un CSV único.')
            shutil.copy2(csv_parts[0],DETAIL_FILE)
        finally:
            if TMP_FOLDER.exists():
                shutil.rmtree(TMP_FOLDER)
        # Conteos desglosados para que 398 vs 342 sea inmediatamente transparente.
        status = result.groupBy('tipo_cero_v4','motivo_diagnostico','diagnostico_estabilidad_v4').count().collect()
        with SUMMARY_FILE.open('w',encoding='utf-8-sig',newline='') as f:
            writer = csv.writer(f)
            writer.writerow(['tipo_cero_v4','motivo_diagnostico_v3','diagnostico_estabilidad_v4','suministros'])
            for row in sorted(status,key=lambda r:(r['tipo_cero_v4'],r['motivo_diagnostico'],r['diagnostico_estabilidad_v4'])):
                writer.writerow([row['tipo_cero_v4'],row['motivo_diagnostico'],row['diagnostico_estabilidad_v4'],row['count']])
        print('\n=== WARMIYAKU V4: AUDITORIA DE CONSUMO ESPERADO ===',flush=True)
        print('Suministros conservados: 1453', flush=True)
        print('Coincidencia mediana V3/V4: 1453 de 1453',flush=True)
        for r in result.groupBy('tipo_cero_v4').count().orderBy('tipo_cero_v4').collect():
            print(f"{r['tipo_cero_v4']}: {r['count']}", flush=True)
        print('--- Cruce referencias cero (V4) con el motivo de V3 ---',flush=True)
        for r in result.filter(F.col('tipo_cero_v4')!='NO_MEDIANA_CERO').groupBy('motivo_diagnostico').count().orderBy('motivo_diagnostico').collect():
            print(f"{r['motivo_diagnostico']}: {r['count']}",flush=True)
        print('--- Diagnostico de estabilidad V4 ---',flush=True)
        for r in result.groupBy('diagnostico_estabilidad_v4').count().orderBy('diagnostico_estabilidad_v4').collect():
            print(f"{r['diagnostico_estabilidad_v4']}: {r['count']}",flush=True)
        print('Detalle:',DETAIL_FILE,flush=True)
        print('Resumen:',SUMMARY_FILE,flush=True)
        print('NO se modificaron IPW, prioridades, interfaz ni bases originales.',flush=True)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
