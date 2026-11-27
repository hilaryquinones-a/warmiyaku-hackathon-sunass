"""WARMIYAKU V6: auditoría comparativa de continuidad y referencia histórica.

No reemplaza V1-V5 ni calcula prioridades oficiales. Compara episodios elevados
con tolerancia de vacío de 9 h (V5) y de 5 minutos (estricta experimental).
Las tasas y los consumos vienen de intervalos reales DS05/DS06, no se reparte
consumo entre horas. La estabilidad histórica se diagnostica por mitades.
"""
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
INPUT = ROOT / 'DATOS' / 'procesados' / 'ds05_ds06_t03_t04_t05'
DETAIL = ROOT / 'DATOS' / 'validacion' / 'ipw_v6_detalle'
SUMMARY = ROOT / 'DATOS' / 'validacion' / 'ipw_v6_resumen'

HIST_DAYS = 28
CURRENT_DAYS = 7
MAX_INTERVAL_H = 9.0  # sensibilidad; no implica que todos sean fiables
MIN_HIST_H = 120.0
MIN_HIST_DAYS = 14
MIN_CURRENT_H = 65.0
MIN_CURRENT_DAYS = 5
EXCESS_RATIO = 1.25
MIN_EXCESS_PER_INTERVAL = 0.2
MIN_EXCESS_PERIOD = 0.5
MIN_VARIATION = 20.0
EPISODE_MIN_H = 24.0
STRICT_GAP_MIN = 5  # PRUEBA, NO regla validada
LOOSE_GAP_H = 9.0   # regla previa V5


def run():
    from pyspark.sql import SparkSession, Window
    from pyspark.sql import functions as F

    if not INPUT.is_dir():
        raise FileNotFoundError(f'No se encuentra la base integrada: {INPUT}')
    spark = (SparkSession.builder.master('local[*]')
             .appName('WARMIYAKU_V6_CONTINUIDAD')
             .config('spark.sql.session.timeZone', 'America/Lima')
             .config('spark.sql.shuffle.partitions', '8')
             .getOrCreate())
    spark.sparkContext.setLogLevel('ERROR')
    try:
        src = spark.read.parquet(str(INPUT))
        required = {'suministro', 'id_medidor', 'cod_tarifa', 'distrito',
                    'fecha_anterior', 'fecha_lectura', 'horas_intervalo',
                    'diferencia_m3', 'estado_intervalo'}
        missing = required - set(src.columns)
        if missing:
            raise ValueError('Faltan columnas: ' + ', '.join(sorted(missing)))
        cat = src.select('suministro', 'id_medidor', 'cod_tarifa', 'distrito').distinct()
        max_date = src.agg(F.max(F.to_date('fecha_lectura')).alias('d')).first()['d']
        if max_date is None:
            raise ValueError('No hay fechas en DS05')
        end_day = max_date - timedelta(days=1)
        beginning = end_day - timedelta(days=CURRENT_DAYS - 1)
        beginning_hist = beginning - timedelta(days=HIST_DAYS)
        split_day = beginning_hist + timedelta(days=HIST_DAYS // 2)
        cutoff = end_day + timedelta(days=1)

        def ts(day):
            return F.to_timestamp(F.lit(datetime.combine(day, datetime.min.time())
                                       .strftime('%Y-%m-%d %H:%M:%S')))

        hstart, split, cstart, end = map(ts, (beginning_hist, split_day, beginning, cutoff))
        rows = (src.select('suministro', 'id_medidor', 'fecha_anterior',
                           'fecha_lectura', 'horas_intervalo', 'diferencia_m3',
                           'estado_intervalo')
                .withColumn('fecha_anterior', F.col('fecha_anterior').cast('timestamp'))
                .withColumn('fecha_lectura', F.col('fecha_lectura').cast('timestamp'))
                .withColumn('horas_intervalo', F.col('horas_intervalo').cast('double'))
                .withColumn('diferencia_m3', F.col('diferencia_m3').cast('double')))
        usable = (rows.filter(F.col('estado_intervalo').isin('VALIDO', 'INTERVALO_PROLONGADO'))
                  .filter(F.col('horas_intervalo').between(0.0000001, MAX_INTERVAL_H))
                  .filter(F.col('diferencia_m3').isNotNull() & (F.col('diferencia_m3') >= 0))
                  .filter(F.col('fecha_anterior').isNotNull() & F.col('fecha_lectura').isNotNull())
                  .filter(F.col('fecha_lectura') > F.col('fecha_anterior')))
        hist = usable.filter((F.col('fecha_anterior') >= hstart) & (F.col('fecha_lectura') < cstart))
        curr = usable.filter((F.col('fecha_anterior') >= cstart) & (F.col('fecha_lectura') < end))
        # Verificar solapamientos entre intervalos elegibles antes de sumar.
        order = Window.partitionBy('suministro', 'id_medidor').orderBy('fecha_anterior', 'fecha_lectura')
        both = hist.unionByName(curr).withColumn('prev_end', F.lag('fecha_lectura').over(order))
        if both.filter(F.col('prev_end') > F.col('fecha_anterior')).limit(1).count():
            raise ValueError('Intervalos elegibles superpuestos. Auditoría detenida.')
        hs = (hist.groupBy('suministro', 'id_medidor')
              .agg(F.sum('diferencia_m3').alias('hist_m3'),
                   F.sum('horas_intervalo').alias('hist_h'),
                   F.countDistinct(F.to_date('fecha_lectura')).alias('hist_dias_fin'),
                   F.sum(F.when(F.col('diferencia_m3') > 0, 1).otherwise(0)).alias('hist_positivos'))
              .withColumn('ref_m3h', F.col('hist_m3') / F.col('hist_h')))
        # Las mitades usan intervalos completamente contenidos; cruzar la mitad
        # implica excluir ese intervalo SOLO para la prueba de estabilidad.
        early = (hist.filter(F.col('fecha_lectura') < split)
                 .groupBy('suministro', 'id_medidor')
                 .agg(F.sum('diferencia_m3').alias('primera_m3'),
                      F.sum('horas_intervalo').alias('primera_h')))
        late = (hist.filter(F.col('fecha_anterior') >= split)
                .groupBy('suministro', 'id_medidor')
                .agg(F.sum('diferencia_m3').alias('segunda_m3'),
                     F.sum('horas_intervalo').alias('segunda_h')))
        cs = (curr.groupBy('suministro', 'id_medidor')
              .agg(F.sum('diferencia_m3').alias('actual_m3'),
                   F.sum('horas_intervalo').alias('actual_h'),
                   F.countDistinct(F.to_date('fecha_lectura')).alias('actual_dias_fin'),
                   F.count('*').alias('actual_intervalos')))
        base = (cat.join(hs, ['suministro', 'id_medidor'], 'left')
                .join(cs, ['suministro', 'id_medidor'], 'left')
                .join(early, ['suministro', 'id_medidor'], 'left')
                .join(late, ['suministro', 'id_medidor'], 'left')
                .withColumn('tasa_primera_m3h', F.col('primera_m3') / F.col('primera_h'))
                .withColumn('tasa_segunda_m3h', F.col('segunda_m3') / F.col('segunda_h')))
        base = (base.withColumn('motivo_v6',
                F.when(F.col('actual_intervalos').isNull(), 'SIN_INTERVALOS_ACTUALES')
                 .when(F.col('actual_dias_fin') < MIN_CURRENT_DAYS, 'DIAS_ACTUALES_INSUFICIENTES')
                 .when(F.col('actual_h') < MIN_CURRENT_H, 'HORAS_ACTUALES_INSUFICIENTES')
                 .when(F.col('hist_dias_fin').isNull(), 'SIN_HISTORICO')
                 .when(F.col('hist_dias_fin') < MIN_HIST_DAYS, 'DIAS_HIST_INSUFICIENTES')
                 .when(F.col('hist_h') < MIN_HIST_H, 'HORAS_HIST_INSUFICIENTES')
                 .when(F.col('ref_m3h') == 0, 'REFERENCIA_CERO')
                 .otherwise('EVALUABLE'))
                .withColumn('esperado_m3', F.col('ref_m3h') * F.col('actual_h'))
                .withColumn('variacion_pct', F.when(F.col('esperado_m3') > 0,
                        100 * (F.col('actual_m3') / F.col('esperado_m3') - 1)))
                .withColumn('ratio_estabilidad',
                    F.when((F.col('tasa_primera_m3h') > 0) & (F.col('tasa_segunda_m3h') > 0),
                           F.greatest('tasa_primera_m3h', 'tasa_segunda_m3h') /
                           F.least('tasa_primera_m3h', 'tasa_segunda_m3h')))
                .withColumn('estabilidad_preliminar',
                    F.when((F.col('primera_h') < 40) | (F.col('segunda_h') < 40) |
                           F.col('primera_h').isNull() | F.col('segunda_h').isNull(), 'SIN_COBERTURA_MITADES')
                     .when((F.col('tasa_primera_m3h') == 0) & (F.col('tasa_segunda_m3h') == 0), 'AMBAS_CERO')
                     .when((F.col('tasa_primera_m3h') == 0) | (F.col('tasa_segunda_m3h') == 0), 'CAMBIO_CERO_POSITIVO')
                     .when(F.col('ratio_estabilidad') > 2, 'CAMBIO_MAYOR_2X')
                     .otherwise('SIN_CAMBIO_MAYOR_2X')))
        # Nota: más de 5 minutos sin observaciones rompen la continuidad
        # estricta; jamás se consideran consumo cero.
        seq = Window.partitionBy('suministro', 'id_medidor').orderBy('fecha_anterior', 'fecha_lectura')
        episodes = (curr.join(hs.select('suministro', 'id_medidor', 'ref_m3h'),
                              ['suministro', 'id_medidor'], 'left')
                    .withColumn('esperado_intervalo', F.col('ref_m3h') * F.col('horas_intervalo'))
                    .withColumn('exceso_intervalo', F.col('diferencia_m3') - F.col('esperado_intervalo'))
                    .withColumn('elevado', (F.col('ref_m3h') > 0) &
                        (F.col('diferencia_m3') >= EXCESS_RATIO * F.col('esperado_intervalo')) &
                        (F.col('exceso_intervalo') >= MIN_EXCESS_PER_INTERVAL))
                    .withColumn('prev_fin', F.lag('fecha_lectura').over(seq))
                    .withColumn('prev_elevado', F.lag('elevado').over(seq))
                    .withColumn('gap_min', (F.unix_timestamp('fecha_anterior') -
                                                F.unix_timestamp('prev_fin')) / 60.0))
        running = seq.rowsBetween(Window.unboundedPreceding, Window.currentRow)
        for key, gap_limit_min in [('estricta', STRICT_GAP_MIN), ('v5', LOOSE_GAP_H * 60)]:
            episodes = episodes.withColumn('start_' + key,
                F.when(F.col('elevado') & F.coalesce(F.col('prev_elevado'), F.lit(False)) &
                       F.col('gap_min').between(0, gap_limit_min), F.lit(0)).otherwise(F.lit(1)))
            episodes = episodes.withColumn('block_' + key,
                F.sum('start_' + key).over(running))

        out = base
        for key in ('estricta', 'v5'):
            ep = (episodes.filter(F.col('elevado'))
                  .groupBy('suministro', 'id_medidor', 'block_' + key)
                  .agg(F.sum('horas_intervalo').alias('episodio_h'),
                       F.min('fecha_anterior').alias('episodio_inicio'),
                       F.max('fecha_lectura').alias('episodio_fin'),
                       F.sum('exceso_intervalo').alias('episodio_exceso_m3')))
            summary = ep.groupBy('suministro', 'id_medidor').agg(
                F.max('episodio_h').alias('max_episodio_h_' + key),
                F.count('*').alias('cantidad_episodios_' + key))
            out = out.join(summary, ['suministro', 'id_medidor'], 'left')
            out = out.withColumn('episodio_24h_' + key,
                F.coalesce(F.col('max_episodio_h_' + key), F.lit(0.0)) >= EPISODE_MIN_H)
            out = out.withColumn('caso_exploratorio_' + key,
                (F.col('motivo_v6') == 'EVALUABLE') &
                F.col('episodio_24h_' + key) &
                (F.col('variacion_pct') >= MIN_VARIATION) &
                ((F.col('actual_m3') - F.col('esperado_m3')) >= MIN_EXCESS_PERIOD))
        out = (out.withColumn('diferencia_continuidad',
                    F.col('caso_exploratorio_v5') & ~F.col('caso_exploratorio_estricta'))
               .withColumn('periodo_inicio', F.lit(str(beginning)))
               .withColumn('periodo_fin', F.lit(str(end_day)))
               .withColumn('metodologia', F.lit('V6_DIAGNOSTICO_NO_PRIORIDAD')))
        if out.filter(F.col('actual_h') > CURRENT_DAYS * 24 + .01).limit(1).count():
            raise ValueError('Cobertura imposible superior a 168 horas')
        n = out.count()
        if n != cat.count() or out.select('suministro', 'id_medidor').distinct().count() != n:
            raise ValueError('Error de conservación de suministros')
        DETAIL.parent.mkdir(parents=True, exist_ok=True)
        out.coalesce(1).write.mode('overwrite').option('header', True).csv(str(DETAIL))
        (out.groupBy('motivo_v6', 'estabilidad_preliminar')
         .agg(F.count('*').alias('cantidad'),
              F.sum(F.when(F.col('caso_exploratorio_v5'), 1).otherwise(0)).alias('casos_regla_v5'),
              F.sum(F.when(F.col('caso_exploratorio_estricta'), 1).otherwise(0)).alias('casos_regla_estricta'))
         .coalesce(1).write.mode('overwrite').option('header', True).csv(str(SUMMARY)))
        print('\n=== WARMIYAKU V6: CONTINUIDAD Y ESTABILIDAD ===')
        print('Suministros conservados:', n)
        print('Casos criterio V5 (calculados en V6):',
              out.filter(F.col('caso_exploratorio_v5')).count())
        print('Casos con continuidad estricta experimental:',
              out.filter(F.col('caso_exploratorio_estricta')).count())
        print('Casos que dependen de permitir huecos >5 minutos:',
              out.filter(F.col('diferencia_continuidad')).count())
        print('Detalle CSV:', DETAIL)
        print('Resumen CSV:', SUMMARY)
        print('No modifica V1-V5, interfaz, bases originales ni SQLite.')
    finally:
        spark.stop()


if __name__ == '__main__':
    run()
