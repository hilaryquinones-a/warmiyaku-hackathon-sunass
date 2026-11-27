"""WARMIYAKU — IPW v3, auditoría de línea base cero (NO reemplaza v1/v2).

Lea la guía antes de ejecutar. Emplea intervalos reales DS05 y el cruce DS06.
Diferencia acumulados; cuenta intervalos <=9h aunque crucen medianoche,
pero NO distribuye volúmenes entre horas/días artificiales. Al reportar el
inicio/fin del intervalo conserva su duración real. La persistencia utiliza
DÍAS DE FINALIZACIÓN de intervalos; NO es una reconstrucción diaria de consumo.

Las cantidades ACTUAL y ESPERADA corresponden al conjunto de horas medido
por intervalos completamente contenidos en la ventana actual; no son totales
semanales completos si faltan horas. Los resultados son provisionales.
"""
from pathlib import Path
import csv

ROOT = Path(__file__).resolve().parent.parent
INPUT = ROOT / 'DATOS' / 'procesados' / 'ds05_ds06_t03_t04_t05'
OUTPUT = ROOT / 'DATOS' / 'procesados' / 'ipw_v3_auditoria'
DIAGNOSTIC = ROOT / 'DATOS' / 'validacion' / 'ipw_v3_resumen.csv'
DETAIL = ROOT / 'DATOS' / 'validacion' / 'ipw_v3_detalle'  # carpeta CSV Spark

WINDOW_DAYS = 7
HIST_DAYS = 28
MAX_INTERVAL_H = 9.0  # análisis de sensibilidad; NO repartir entre horas
MIN_REF_H = 120.0
MIN_REF_DAYS = 14
MIN_CURRENT_H = 65.0
MIN_CURRENT_DAYS = 5
MIN_DAY_COVER_H = 9.0
MIN_CONSECUTIVE_DAYS = 2
MIN_CASE_VARIATION = 20.0
MIN_EXCESS_M3 = 0.5  # evitar alertas por diferencias muy pequeñas; provisional
WEIGHTS = {'E': .30, 'V': .25, 'P': .20, 'D': .20, 'C': .05}


def ipw_formula(e, v, p, d, c):
    parts = [e, v, p, d, c]
    if any(x is None or not 0 <= x <= 100 for x in parts):
        raise ValueError('Los cinco componentes deben encontrarse entre 0 y 100')
    return round(.30*e + .25*v + .20*p + .20*d + .05*c, 4)


def main():
    from pyspark.sql import SparkSession, Window
    from pyspark.sql import functions as F
    if not INPUT.is_dir():
        raise FileNotFoundError(f'No se encuentra el Parquet integrado: {INPUT}')

    spark = (SparkSession.builder.master('local[*]')
             .appName('WARMIYAKU_IPW_v3_auditoria')
             .config('spark.sql.session.timeZone', 'America/Lima')
             .config('spark.sql.shuffle.partitions', '8').getOrCreate())
    spark.sparkContext.setLogLevel('ERROR')
    try:
        raw = spark.read.parquet(str(INPUT))
        required = {'suministro', 'id_medidor', 'cod_tarifa', 'distrito',
                    'fecha_lectura', 'fecha_anterior', 'horas_intervalo',
                    'diferencia_m3', 'estado_intervalo'}
        missing = required.difference(raw.columns)
        if missing:
            raise ValueError('Faltan columnas: ' + ', '.join(sorted(missing)))
        catalog = raw.select('suministro', 'id_medidor', 'cod_tarifa', 'distrito').distinct()
        last_date = raw.agg(F.max(F.to_date('fecha_lectura')).alias('d')).first()['d']
        if last_date is None:
            raise ValueError('No hay fecha de lectura.')
        # Se excluye el último día de DS05, que puede estar incompleto.
        fin = F.date_sub(F.lit(last_date.isoformat()), 1)
        start = F.date_sub(fin, WINDOW_DAYS-1)
        hist_start = F.date_sub(start, HIST_DAYS)
        start_ts = F.to_timestamp(F.concat(F.date_format(start, 'yyyy-MM-dd'), F.lit(' 00:00:00')))
        hist_start_ts = F.to_timestamp(F.concat(F.date_format(hist_start, 'yyyy-MM-dd'), F.lit(' 00:00:00')))
        end_exclusive = F.to_timestamp(F.concat(F.date_format(F.date_add(fin, 1), 'yyyy-MM-dd'), F.lit(' 00:00:00')))
        # No utilizar intervalos >9h, negativos ni retrocesos. Esos casos se
        # cuentan para diagnóstico, nunca se tratan como consumo igual a cero.
        intervals = (raw.withColumn('horas_intervalo', F.col('horas_intervalo').cast('double'))
                     .withColumn('diferencia_m3', F.col('diferencia_m3').cast('double'))
                     .withColumn('fecha_lectura', F.col('fecha_lectura').cast('timestamp'))
                     .withColumn('fecha_anterior', F.col('fecha_anterior').cast('timestamp')))
        eligible = (intervals.filter(F.col('estado_intervalo').isin('VALIDO', 'INTERVALO_PROLONGADO'))
                    .filter((F.col('horas_intervalo') > 0) & (F.col('horas_intervalo') <= MAX_INTERVAL_H))
                    .filter(F.col('diferencia_m3').isNotNull() & (F.col('diferencia_m3') >= 0))
                    .filter((F.col('fecha_anterior') >= hist_start_ts) &
                            (F.col('fecha_lectura') < end_exclusive)))
        # No sumamos índices acumulados. Cada fila representa UNA diferencia
        # de contador, atribuida al intervalo completo [anterior, lectura].
        hist = eligible.filter(F.col('fecha_lectura') < start_ts)
        curr = eligible.filter(F.col('fecha_anterior') >= start_ts)
        # Para impedir superposición en bordes, excluimos intervalos que
        # cruzan exactamente el límite entre histórico y actual; no asignamos
        # parte de ese volumen a ninguna ventana.
        base_day = (hist.withColumn('dia_fin', F.to_date('fecha_lectura'))
                    .groupBy('suministro','id_medidor','dia_fin')
                    .agg(F.sum('horas_intervalo').alias('h'),
                         F.sum('diferencia_m3').alias('m3'))
                    .filter(F.col('h') >= MIN_DAY_COVER_H)
                    .withColumn('tasa', F.col('m3') / F.col('h')))
        baseline = (base_day.groupBy('suministro','id_medidor')
                    .agg(F.count('*').alias('dias_hist_elegibles'),
                         F.sum('h').alias('horas_hist_elegibles'),
                         F.sum(F.when(F.col('m3') > 0, 1).otherwise(0)).alias('dias_hist_positivos'),
                         F.sum(F.when(F.col('m3') == 0, 1).otherwise(0)).alias('dias_hist_cero'),
                         F.sum('m3').alias('consumo_hist_m3'),
                         F.expr('percentile_approx(tasa, 0.5, 10000)').alias('tasa_ref_m3h'),
                         F.expr('percentile_approx(IF(tasa > 0, tasa, NULL), 0.5, 10000)').alias('mediana_tasa_positiva_m3h')))
        # Días de finalización para persistencia; NO repartimos m³ por hora ni
        # declaramos que todo el volumen se consumió durante ese día.
        curr_day = (curr.withColumn('dia_fin', F.to_date('fecha_lectura'))
                    .groupBy('suministro','id_medidor','dia_fin')
                    .agg(F.sum('horas_intervalo').alias('h'),
                         F.sum('diferencia_m3').alias('m3'),
                         F.count('*').alias('intervalos'))
                    .filter(F.col('h') >= MIN_DAY_COVER_H))
        curr_day = (curr_day.join(baseline, ['suministro','id_medidor'],'left')
                    .withColumn('esperado_dia_fin_m3', F.col('h')*F.col('tasa_ref_m3h'))
                    .withColumn('dia_con_exceso', (F.col('tasa_ref_m3h') > 0) &
                                (F.col('m3') >= F.col('esperado_dia_fin_m3') * 1.25) &
                                ((F.col('m3')-F.col('esperado_dia_fin_m3')) >= .2)))
        # Cadenas de días calendario de finalización: indicio de persistencia,
        # no días completos medidos ni confirmación de fuga.
        anoms = curr_day.filter(F.col('dia_con_exceso'))
        w = Window.partitionBy('suministro','id_medidor').orderBy('dia_fin')
        chains = (anoms.withColumn('bloque', F.datediff('dia_fin',F.lit('1970-01-01')) - F.row_number().over(w))
                  .groupBy('suministro','id_medidor','bloque').count()
                  .groupBy('suministro','id_medidor').agg(F.max('count').alias('dias_persistencia_indicativa')))
        # El consumo actual (y sus horas) se obtiene de todos los intervalos
        # elegibles de la ventana, no solo de los días con 9h de cobertura.
        actual = (curr.groupBy('suministro','id_medidor')
                  .agg(F.sum('diferencia_m3').alias('consumo_actual_m3'),
                       F.sum('horas_intervalo').alias('horas_actuales_cubiertas'),
                       F.count('*').alias('intervalos_actuales')))
        day_stats = (curr_day.groupBy('suministro','id_medidor')
                     .agg(F.count('*').alias('dias_actuales_con_cobertura'),
                          F.sum(F.when(F.col('dia_con_exceso'),1).otherwise(0)).alias('dias_con_exceso')))
        total = (catalog.join(baseline,['suministro','id_medidor'],'left')
                 .join(actual,['suministro','id_medidor'],'left')
                 .join(day_stats,['suministro','id_medidor'],'left')
                 .join(chains,['suministro','id_medidor'],'left')
                 .fillna({'dias_persistencia_indicativa':0,'dias_con_exceso':0,
                          'dias_actuales_con_cobertura':0,'intervalos_actuales':0,
                          'dias_hist_elegibles':0,'dias_hist_positivos':0,'dias_hist_cero':0}))
        # La mediana puede ser cero incluso cuando hubo días con consumo positivo.
        # Se separan ambos casos, SIN sustituir automáticamente la referencia.
        total = total.withColumn('detalle_referencia_cero',
                     F.when((F.col('tasa_ref_m3h') == 0) & (F.col('dias_hist_positivos') == 0),
                            'TODOS_LOS_DIAS_HISTORICOS_CERO')
                      .when((F.col('tasa_ref_m3h') == 0) & (F.col('dias_hist_positivos') > 0),
                            'MEDIANA_CERO_CON_DIAS_POSITIVOS')
                      .otherwise(F.lit(None).cast('string')))
        total = total.withColumn('fraccion_dias_hist_cero',
                     F.when(F.col('dias_hist_elegibles') > 0,
                            F.round(F.col('dias_hist_cero')/F.col('dias_hist_elegibles'),4)))
        total = total.withColumn('motivo_diagnostico',
                F.when(F.col('intervalos_actuales') == 0,'SIN_INTERVALOS_ACTUALES_0_A_9H')
                 .when(F.col('dias_actuales_con_cobertura') < MIN_CURRENT_DAYS,'DIAS_ACTUALES_INSUFICIENTES')
                 .when(F.col('horas_actuales_cubiertas') < MIN_CURRENT_H,'HORAS_ACTUALES_INSUFICIENTES')
                 .when(F.col('dias_hist_elegibles') < MIN_REF_DAYS,'DIAS_HISTORICOS_INSUFICIENTES')
                 .when(F.col('horas_hist_elegibles') < MIN_REF_H,'HORAS_HISTORICAS_INSUFICIENTES')
                 .when(F.col('tasa_ref_m3h').isNull(),'SIN_REFERENCIA')
                 .when(F.col('tasa_ref_m3h') == 0,'REFERENCIA_CERO_REVISAR')
                 .otherwise('EVALUABLE'))
        total = (total.withColumn('datos_suficientes',F.col('motivo_diagnostico') == 'EVALUABLE')
                 .withColumn('consumo_esperado_m3', F.when(F.col('tasa_ref_m3h').isNotNull() &
                                  F.col('horas_actuales_cubiertas').isNotNull(),
                                  F.col('tasa_ref_m3h') * F.col('horas_actuales_cubiertas')))
                 .withColumn('volumen_excedente_m3',F.when(F.col('datos_suficientes'),
                                 F.greatest(F.col('consumo_actual_m3')-F.col('consumo_esperado_m3'),F.lit(0.0))))
                 .withColumn('variacion_pct',F.when(F.col('datos_suficientes'),
                           F.round(100*(F.col('consumo_actual_m3')/F.col('consumo_esperado_m3')-1),2))))
        # Tarifa referencial agua+IGV, NO factura. T03 por tramo no aplicable
        # sin ciclo mensual; se usa precio 8.82 únicamente como escenario base.
        water = (F.when(F.col('cod_tarifa')=='T03',8.82)
                 .when(F.col('cod_tarifa')=='T04',9.46)
                 .when(F.col('cod_tarifa')=='T05',5.80))
        total = total.withColumn('impacto_agua_igv_referencial_soles',
                  F.when(F.col('datos_suficientes'),F.round(F.col('volumen_excedente_m3')*water*1.18,2)))
        valid = total.filter(F.col('datos_suficientes'))
        # Percentiles experimentales frente al conjunto evaluable. La alta
        # cantidad de ceros empata percentiles; es normal, revisar sensibilidad.
        def percent(col):
            return F.round(100*F.percent_rank().over(Window.orderBy(F.col(col))),2)
        valid = (valid.withColumn('E', percent('impacto_agua_igv_referencial_soles'))
                 .withColumn('V', percent('volumen_excedente_m3'))
                 .withColumn('P', F.round(100*F.least(F.col('dias_persistencia_indicativa') / 7.0,F.lit(1.0)),2))
                 .withColumn('D', percent('variacion_pct'))
                 .withColumn('C', F.when(F.col('cod_tarifa') == 'T05',100.0).otherwise(0.0))
                 .withColumn('puntaje_ipw', F.round(F.col('E')*.30+F.col('V')*.25+
                                         F.col('P')*.20+F.col('D')*.20+F.col('C')*.05,2)))
        criterion = ((F.col('volumen_excedente_m3') >= MIN_EXCESS_M3) &
                     (F.col('variacion_pct') >= MIN_CASE_VARIATION) &
                     (F.col('dias_persistencia_indicativa') >= MIN_CONSECUTIVE_DAYS))
        valid = (valid.withColumn('es_caso_anomalo',criterion)
                 .withColumn('prioridad',F.when(~criterion,'Sin anomalía evaluable')
                             .when(F.col('puntaje_ipw') >= 75,'Alta')
                             .when(F.col('puntaje_ipw') >= 50,'Media').otherwise('Baja')))
        excluded = (total.filter(~F.col('datos_suficientes'))
                    .withColumn('prioridad',F.when(F.col('motivo_diagnostico') == 'REFERENCIA_CERO_REVISAR',
                                 'Referencia cero: revisión').otherwise('Datos insuficientes'))
                    .withColumn('es_caso_anomalo',F.lit(False))
                    .withColumn('E',F.lit(None).cast('double'))
                    .withColumn('V',F.lit(None).cast('double'))
                    .withColumn('P',F.lit(None).cast('double'))
                    .withColumn('D',F.lit(None).cast('double'))
                    .withColumn('C',F.lit(None).cast('double'))
                    .withColumn('puntaje_ipw',F.lit(None).cast('double')))
        result = (valid.unionByName(excluded, allowMissingColumns=True)
                  .withColumn('periodo_inicio',start)
                  .withColumn('periodo_fin',fin)
                  .withColumn('metodologia',F.lit('IPW_V3_AUDITORIA_REFERENCIAS_CERO_NO_CALIBRADO')))
        # Control conservador: ningún intervalo acumulado de 7 días puede
        # representar más de 168 h de cobertura. No se extrapolan horas faltantes.
        if result.filter(F.col('horas_actuales_cubiertas') > WINDOW_DAYS * 24 + 1e-3).limit(1).count():
            raise ValueError('Cobertura actual supera las horas del periodo: revisar intervalos')
        # Trazabilidad: referencias cero se separan; jamás se reemplazan por
        # la mediana de los días positivos de modo automático.
        # Auditoría por suministro, verificable por CSV, independiente de v1.
        n = result.count()
        expected = catalog.count()
        if n != expected or result.select('suministro','id_medidor').distinct().count() != expected:
            raise ValueError('Error de conservación de suministros; no se escribieron resultados')
        OUTPUT.parent.mkdir(parents=True,exist_ok=True)
        DIAGNOSTIC.parent.mkdir(parents=True,exist_ok=True)
        result.write.mode('overwrite').parquet(str(OUTPUT))
        result.coalesce(1).write.mode('overwrite').option('header',True).csv(str(DETAIL))
        (result.groupBy('prioridad','motivo_diagnostico').count()
         .coalesce(1).write.mode('overwrite').option('header',True).csv(str(DIAGNOSTIC)))
        print('\n=== WARMIYAKU IPW V2 ===', flush=True)
        print('Suministros conservados:',n, flush=True)
        for r in result.groupBy('prioridad').count().orderBy('prioridad').collect():
            print(f"{r['prioridad']}: {r['count']}",flush=True)
        print('Detalle de referencia cero:', flush=True)
        for r in result.filter(F.col('detalle_referencia_cero').isNotNull()).groupBy('detalle_referencia_cero').count().collect():
            print(f"  {r['detalle_referencia_cero']}: {r['count']}", flush=True)
        print('Detalles CSV:',DETAIL,flush=True)
        print('Resumen CSV:',DIAGNOSTIC,flush=True)
        print('NO se modificaron archivos v1/v2, interfaz, bases originales ni SQLite.',flush=True)
    finally:
        spark.stop()

if __name__ == '__main__':
    main()
