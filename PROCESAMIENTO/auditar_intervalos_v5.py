"""WARMIYAKU V5 — auditoría temporal, SIN reemplazar el IPW operativo.

Trabaja con diferencias reales de DS05 integradas con DS06. No reparte
consumo por hora o día. Reconoce intervalos nocturnos y cruces de medianoche.
Construye episodios de intervalos elevados consecutivos en tiempo real.
No confirma fugas ni altera reportes, interfaz o historia SQLite.
"""
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
INPUT = ROOT / 'DATOS' / 'procesados' / 'ds05_ds06_t03_t04_t05'
OUT_DETAIL = ROOT / 'DATOS' / 'validacion' / 'ipw_v5_detalle'
OUT_SUMMARY = ROOT / 'DATOS' / 'validacion' / 'ipw_v5_resumen'

HIST_DAYS = 28
WINDOW_DAYS = 7
MAX_INTERVAL_H = 9.0
MIN_HIST_H = 120.0
MIN_HIST_DAYS = 14
MIN_CURR_H = 65.0
MIN_CURR_DAYS = 5
GAP_BREAK_H = 9.0   # un vacío >9h interrumpe el episodio
EXCESS_PCT = 25.0
MIN_EXCESS_INTERVAL_M3 = .2
EPISODE_H_MIN = 24.0  # prueba de sensibilidad, NO umbral validado


def main():
    from pyspark.sql import SparkSession, Window
    from pyspark.sql import functions as F

    if not INPUT.is_dir():
        raise FileNotFoundError(f'Falta el Parquet de entrada: {INPUT}')
    spark = (SparkSession.builder.master('local[*]')
             .appName('WARMIYAKU_IPW_v5_auditoria_intervalos')
             .config('spark.sql.session.timeZone', 'America/Lima')
             .config('spark.sql.shuffle.partitions', '8')
             .getOrCreate())
    spark.sparkContext.setLogLevel('ERROR')
    try:
        raw = spark.read.parquet(str(INPUT))
        need = {'suministro','id_medidor','cod_tarifa','distrito','fecha_lectura',
                'fecha_anterior','horas_intervalo','diferencia_m3','estado_intervalo'}
        if need - set(raw.columns):
            raise ValueError('Faltan columnas: ' + str(sorted(need - set(raw.columns))))

        catalog = raw.select('suministro','id_medidor','cod_tarifa','distrito').distinct()
        max_day = raw.select(F.max(F.to_date('fecha_lectura')).alias('d')).first()['d']
        if max_day is None:
            raise ValueError('No hay fechas en DS05')
        from datetime import datetime, timedelta
        last_day = max_day - timedelta(days=1)  # excluimos último día posiblemente parcial
        start_day = last_day - timedelta(days=WINDOW_DAYS-1)
        hist_day = start_day - timedelta(days=HIST_DAYS)
        # límites locales exactos sin sumar consumos a una fecha no observada
        start_t = datetime.combine(start_day, datetime.min.time())
        hist_t = datetime.combine(hist_day, datetime.min.time())
        stop_t = datetime.combine(last_day + timedelta(days=1), datetime.min.time())
        start = F.to_timestamp(F.lit(start_t.strftime('%Y-%m-%d %H:%M:%S')))
        hstart = F.to_timestamp(F.lit(hist_t.strftime('%Y-%m-%d %H:%M:%S')))
        stop = F.to_timestamp(F.lit(stop_t.strftime('%Y-%m-%d %H:%M:%S')))

        base = (raw.select('suministro','id_medidor','fecha_anterior','fecha_lectura',
                           'horas_intervalo','diferencia_m3','estado_intervalo')
                .withColumn('fecha_anterior',F.col('fecha_anterior').cast('timestamp'))
                .withColumn('fecha_lectura',F.col('fecha_lectura').cast('timestamp'))
                .withColumn('horas_intervalo',F.col('horas_intervalo').cast('double'))
                .withColumn('diferencia_m3',F.col('diferencia_m3').cast('double')))
        eligible = (base.filter(F.col('estado_intervalo').isin('VALIDO','INTERVALO_PROLONGADO'))
                    .filter((F.col('horas_intervalo')>0)&(F.col('horas_intervalo')<=MAX_INTERVAL_H))
                    .filter((F.col('diferencia_m3')>=0)&F.col('diferencia_m3').isNotNull())
                    .filter(F.col('fecha_anterior').isNotNull() & F.col('fecha_lectura').isNotNull())
                    .filter(F.col('fecha_lectura')>F.col('fecha_anterior')))
        # Todos los intervalos seleccionados deben estar COMPLETAMENTE dentro del periodo.
        hist = eligible.filter((F.col('fecha_anterior')>=hstart)&(F.col('fecha_lectura')<start))
        curr = eligible.filter((F.col('fecha_anterior')>=start)&(F.col('fecha_lectura')<stop))

        # Comprobar intervalos repetidos o solapados antes de acumular horas o m3.
        order = Window.partitionBy('suministro','id_medidor').orderBy('fecha_anterior','fecha_lectura')
        whole = hist.unionByName(curr)
        whole = whole.withColumn('prev_fin', F.lag('fecha_lectura').over(order))
        bad = whole.filter(F.col('prev_fin') > F.col('fecha_anterior')).limit(1).count()
        if bad:
            raise ValueError('Se detectaron intervalos superpuestos. Detener auditoría, no sumar consumo.')
        # Tasa ponderada del periodo histórico; no implica consumos por hora recreados.
        hist_stats = (hist.groupBy('suministro','id_medidor')
                      .agg(F.sum('diferencia_m3').alias('hist_m3'),
                           F.sum('horas_intervalo').alias('hist_h'),
                           F.countDistinct(F.to_date('fecha_lectura')).alias('hist_dias_con_fin'),
                           F.count('*').alias('hist_intervalos'),
                           F.sum(F.when(F.col('diferencia_m3')>0,1).otherwise(0)).alias('hist_intervalos_positivos'),
                           F.expr('percentile_approx(diferencia_m3 / horas_intervalo, 0.5, 10000)').alias('mediana_tasa_intervalos_m3h'))
                      .withColumn('tasa_ponderada_hist_m3h',F.col('hist_m3')/F.col('hist_h')))
        curr_stats = (curr.groupBy('suministro','id_medidor')
                      .agg(F.sum('diferencia_m3').alias('actual_m3_intervalos'),
                           F.sum('horas_intervalo').alias('actual_h_observadas'),
                           F.countDistinct(F.to_date('fecha_lectura')).alias('actual_dias_con_fin'),
                           F.count('*').alias('actual_intervalos'),
                           F.sum(F.when(F.to_date('fecha_anterior')!=F.to_date('fecha_lectura'),1).otherwise(0)).alias('intervalos_cruzan_medianoche')))
        meta = (catalog.join(hist_stats,['suministro','id_medidor'],'left')
                .join(curr_stats,['suministro','id_medidor'],'left'))
        meta = meta.withColumn('motivo_v5',
            F.when(F.col('actual_intervalos').isNull(),'SIN_INTERVALOS_ACTUALES_ELEGIBLES')
             .when(F.col('actual_dias_con_fin')<MIN_CURR_DAYS,'DIAS_ACTUALES_INSUFICIENTES')
             .when(F.col('actual_h_observadas')<MIN_CURR_H,'HORAS_ACTUALES_INSUFICIENTES')
             .when(F.col('hist_intervalos').isNull(),'SIN_HISTORICO_ELEGIBLE')
             .when(F.col('hist_dias_con_fin')<MIN_HIST_DAYS,'DIAS_HISTORICOS_INSUFICIENTES')
             .when(F.col('hist_h')<MIN_HIST_H,'HORAS_HISTORICAS_INSUFICIENTES')
             .when(F.col('tasa_ponderada_hist_m3h')==0,'REFERENCIA_CERO_REVISAR')
             .otherwise('EVALUABLE'))

        # Persistencia: intervalos consecutivos con tasas superiores a referencia
        # y exceso mínimo en m3. Interrupciones >9h o intervalos no elevados rompen
        # el episodio. Un episodio suma solo horas realmente medidas, no días ficticios.
        candidates = (curr.join(hist_stats.select('suministro','id_medidor','tasa_ponderada_hist_m3h'),
                                ['suministro','id_medidor'],'left')
                     .withColumn('esperado_intervalo_m3',F.col('tasa_ponderada_hist_m3h')*F.col('horas_intervalo'))
                     .withColumn('exceso_intervalo_m3',F.col('diferencia_m3')-F.col('esperado_intervalo_m3'))
                     .withColumn('elevado', (F.col('tasa_ponderada_hist_m3h')>0) &
                         (F.col('diferencia_m3')>=F.col('esperado_intervalo_m3')*(1+EXCESS_PCT/100.0)) &
                         (F.col('exceso_intervalo_m3')>=MIN_EXCESS_INTERVAL_M3)))
        seq = Window.partitionBy('suministro','id_medidor').orderBy('fecha_anterior','fecha_lectura')
        candidates = candidates.withColumn('fin_previo',F.lag('fecha_lectura').over(seq))
        candidates = candidates.withColumn('elevado_previo',F.lag('elevado').over(seq))
        candidates = candidates.withColumn('salto_h',
             (F.unix_timestamp('fecha_anterior')-F.unix_timestamp('fin_previo'))/3600.0)
        candidates = candidates.withColumn('inicio_bloque',
            F.when(F.col('elevado') & F.coalesce(F.col('elevado_previo'),F.lit(False)) &
                  (F.col('salto_h')>=0)&(F.col('salto_h')<=GAP_BREAK_H),0).otherwise(1))
        seq_running = seq.rowsBetween(Window.unboundedPreceding,Window.currentRow)
        candidates = candidates.withColumn('bloque', F.sum('inicio_bloque').over(seq_running))
        ep = (candidates.filter(F.col('elevado'))
              .groupBy('suministro','id_medidor','bloque')
              .agg(F.sum('horas_intervalo').alias('episodio_h_medidas'),
                   F.sum('exceso_intervalo_m3').alias('episodio_exceso_m3'),
                   F.min('fecha_anterior').alias('episodio_inicio'),
                   F.max('fecha_lectura').alias('episodio_fin'),
                   F.count('*').alias('episodio_n_intervalos')))
        ep_sum = (ep.groupBy('suministro','id_medidor')
                  .agg(F.max('episodio_h_medidas').alias('max_episodio_h_medidas'),
                       F.max('episodio_n_intervalos').alias('max_intervalos_elevados_seguidos'),
                       F.count('*').alias('numero_episodios_elevados')))
        result = meta.join(ep_sum,['suministro','id_medidor'],'left')
        result = (result.withColumn('esperado_m3_para_horas_observadas',
                      F.when(F.col('tasa_ponderada_hist_m3h').isNotNull(),
                             F.col('tasa_ponderada_hist_m3h')*F.col('actual_h_observadas')))
                  .withColumn('esperado_mediana_intervalos_m3',
                      F.when(F.col('mediana_tasa_intervalos_m3h').isNotNull(),
                             F.col('mediana_tasa_intervalos_m3h')*F.col('actual_h_observadas')))
                  .withColumn('variacion_pct_v5',F.when((F.col('motivo_v5')=='EVALUABLE') &
                              (F.col('esperado_m3_para_horas_observadas')>0),
                           F.round(100*(F.col('actual_m3_intervalos')/
                                   F.col('esperado_m3_para_horas_observadas')-1),2)))
                  .withColumn('episodio_24h_medidas',F.coalesce(F.col('max_episodio_h_medidas'),F.lit(0.0))>=EPISODE_H_MIN)
                  .withColumn('criterio_exploratorio_v5',
                       (F.col('motivo_v5')=='EVALUABLE') & F.col('episodio_24h_medidas') &
                       (F.col('variacion_pct_v5')>=20) &
                       ((F.col('actual_m3_intervalos')-F.col('esperado_m3_para_horas_observadas'))>=0.5))
                  .withColumn('tipo_historial_cero_v5',
                      F.when((F.col('tasa_ponderada_hist_m3h')==0)&(F.col('hist_intervalos_positivos')==0),
                             'TODOS_LOS_INTERVALOS_HISTORICOS_CERO')
                       .when(F.col('mediana_tasa_intervalos_m3h')==0, 'MEDIANA_INTERVALOS_CERO_CON_POSITIVOS')
                       .otherwise('OTRO'))
                  .withColumn('periodo_inicio_v5',F.lit(start_day.isoformat()))
                  .withColumn('periodo_fin_v5',F.lit(last_day.isoformat()))
                  .withColumn('version',F.lit('V5_EXPLORATORIA_NO_PRIORIDADES')))
        # Intervalos disjuntos: cobertura no puede superar 168 horas por suministro.
        if result.filter(F.col('actual_h_observadas')>WINDOW_DAYS*24+1e-2).limit(1).count():
            raise ValueError('Cobertura >168h en una semana: revisar intervalos.')
        n = result.count()
        if n != catalog.count() or result.select('suministro','id_medidor').distinct().count()!=n:
            raise ValueError('Error en conservación de suministros')
        OUT_DETAIL.parent.mkdir(parents=True,exist_ok=True)
        result.coalesce(1).write.mode('overwrite').option('header','true').csv(str(OUT_DETAIL))
        (result.groupBy('motivo_v5','criterio_exploratorio_v5').count()
         .coalesce(1).write.mode('overwrite').option('header','true').csv(str(OUT_SUMMARY)))
        print('\n=== WARMIYAKU V5 - AUDITORIA TEMPORAL ===',flush=True)
        print('Suministros conservados:',n,flush=True)
        for r in result.groupBy('motivo_v5').count().orderBy('motivo_v5').collect():
            print(f"{r['motivo_v5']}: {r['count']}",flush=True)
        print('Casos según criterio EXPLORATORIO (NO prioridad):',
              result.filter('criterio_exploratorio_v5').count(),flush=True)
        print('CSV detalle en:',OUT_DETAIL,flush=True)
        print('CSV resumen en:',OUT_SUMMARY,flush=True)
        print('Sin modificar V1-V4, Streamlit, SQLite ni bases originales.',flush=True)
    finally:
        spark.stop()

if __name__=='__main__':
    main()
