"""WARMIYAKU IPW V7 CORREGIDA: evita inferir códigos de tarifa como horas/fechas.

No modifica interfaz, datos originales, V1–V6 ni historial SQLite.
No afirma fugas confirmadas ni facturación oficial. Reglas y umbrales por calibrar.
Input: DATOS/validacion/ipw_v6_detalle (CSV Spark de V6).
Output: DATOS/validacion/ipw_v7_detalle y ipw_v7_resumen (CSV Spark).

Los volúmenes observados se calcularon en V6 con diferencias de lecturas y
solo corresponden a horas efectivamente observadas del 24–30/10/2026;
no representan una semana completa si existen huecos. "Consumo esperado" es
la tasa ponderada en el historial * horas observadas comparables. El criterio
5 min de continuidad es experimental, NO umbral operativo validado.
"""
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
INPUT = ROOT / 'DATOS' / 'validacion' / 'ipw_v6_detalle'
DETAIL = ROOT / 'DATOS' / 'validacion' / 'ipw_v7_corregido_detalle'
SUMMARY = ROOT / 'DATOS' / 'validacion' / 'ipw_v7_corregido_resumen'
WEIGHTS = {'E': 0.30, 'V': 0.25, 'P': 0.20, 'D': 0.20, 'C': 0.05}


def formula_ipw(e, v, p, d, c):
    vals = (e, v, p, d, c)
    if any(x is None or not 0 <= x <= 100 for x in vals):
        raise ValueError('Cada indicador debe estar entre 0 y 100')
    return round(sum(a*b for a,b in zip(vals, WEIGHTS.values())), 2)


def run():
    from pyspark.sql import SparkSession, Window
    from pyspark.sql import functions as F

    if not INPUT.is_dir():
        raise FileNotFoundError('Falta ipw_v6_detalle. Ejecuta antes la auditoría V6: ' + str(INPUT))
    spark = (SparkSession.builder.master('local[*]')
             .appName('WARMIYAKU_IPW_V7_VALIDACION')
             .config('spark.sql.session.timeZone', 'America/Lima')
             .config('spark.sql.shuffle.partitions', '8').getOrCreate())
    spark.sparkContext.setLogLevel('ERROR')
    try:
        # IMPORTANTE: todos los valores CSV se leen inicialmente como TEXTO.
        # inferSchema=True interpreta 'T03', 'T04' y 'T05' como horas.
        df = spark.read.option('header', True).option('inferSchema', False).csv(str(INPUT))
        df = df.withColumn('cod_tarifa', F.upper(F.trim(F.col('cod_tarifa'))))
        needed = {'suministro','id_medidor','cod_tarifa','motivo_v6',
                  'estabilidad_preliminar','actual_m3','esperado_m3',
                  'actual_h','hist_h','variacion_pct','max_episodio_h_estricta',
                  'caso_exploratorio_estricta','periodo_inicio','periodo_fin'}
        missing = needed - set(df.columns)
        if missing:
            raise ValueError('Faltan columnas del detalle V6: '+', '.join(sorted(missing)))
        # Control obligatorio: la categoría debe ser un código T03, T04 o T05.
        categorias_invalidas = df.filter(
            F.col('cod_tarifa').isNull() | (~F.col('cod_tarifa').isin('T03','T04','T05')))
        if categorias_invalidas.limit(1).count():
            muestras = [r[0] for r in categorias_invalidas.select('cod_tarifa').distinct().limit(8).collect()]
            raise ValueError(f'Códigos tarifarios incorrectos; no se calculó el índice: {muestras}')
        conteo_tarifas = {r['cod_tarifa']: r['count'] for r in df.groupBy('cod_tarifa').count().collect()}
        print('Tarifas leídas como códigos:', conteo_tarifas, flush=True)
        for c in ['actual_m3','esperado_m3','actual_h','hist_h',
                  'variacion_pct','max_episodio_h_estricta']:
            df = df.withColumn(c, F.col(c).cast('double'))
        if df.schema['caso_exploratorio_estricta'].dataType.simpleString() != 'boolean':
            df = df.withColumn('caso_exploratorio_estricta',
                               F.lower(F.col('caso_exploratorio_estricta').cast('string')) == 'true')
        count = df.count()
        if count != df.select('suministro','id_medidor').distinct().count():
            raise ValueError('Hay suministros/medidores duplicados; auditoría detenida')
        if count != 1453:
            raise ValueError(f'Se esperaban 1453 suministros del conjunto T03–T05; hay {count}')
        if df.filter(F.col('actual_h') > 168.01).limit(1).count():
            raise ValueError('Cobertura imposible mayor de 168 h')
        if df.filter((F.col('actual_m3') < 0) | (F.col('esperado_m3') < 0)).limit(1).count():
            raise ValueError('Consumos negativos detectados')
        valid_stable = ((F.col('motivo_v6')=='EVALUABLE') &
                        (F.col('estabilidad_preliminar')=='SIN_CAMBIO_MAYOR_2X') &
                        (F.col('esperado_m3') > 0))
        df = df.withColumn('referencia_apta_v7', valid_stable)
        # Conservar diagnóstico y nunca confundir insuficiencia con baja prioridad.
        df = df.withColumn('estado_ipw_v7',
             F.when(F.col('motivo_v6')=='REFERENCIA_CERO','Referencia cero: revisión')
              .when(F.col('motivo_v6')!='EVALUABLE','Datos insuficientes')
              .when(F.col('estabilidad_preliminar')=='SIN_COBERTURA_MITADES',
                    'Referencia sin contraste suficiente')
              .when(F.col('estabilidad_preliminar')!='SIN_CAMBIO_MAYOR_2X',
                    'Referencia inestable: revisión')
              .when(~F.col('caso_exploratorio_estricta'), 'Sin anomalía evaluable')
              .otherwise('Candidato con referencia estable'))
        df = (df.withColumn('exceso_m3',F.when(F.col('referencia_apta_v7'),
                       F.greatest(F.col('actual_m3')-F.col('esperado_m3'),F.lit(0.0))))
                 .withColumn('persistencia_h_medidas',
                       F.when(F.col('referencia_apta_v7'),
                       F.coalesce(F.col('max_episodio_h_estricta'),F.lit(0.0)))))
        # Impacto económico REFERENCIAL: sólo agua e IGV, costo por unidad fijo.
        # T03 es precio de tramo inicial únicamente para comparar sensibilidad;
        # faltan ciclo mensual, tramos efectivos y confirmación de alcantarillado.
        tarifa = (F.when(F.col('cod_tarifa')=='T03',F.lit(8.82))
                    .when(F.col('cod_tarifa')=='T04',F.lit(9.46))
                    .when(F.col('cod_tarifa')=='T05',F.lit(5.80)))
        df = df.withColumn('impacto_agua_igv_referencial_s',
                F.when(F.col('referencia_apta_v7'),
                    F.round(F.col('exceso_m3') * tarifa * F.lit(1.18),2)))
        # Nunca aceptar costes vacíos por fallo de tarifa.
        if df.filter(F.col('referencia_apta_v7') &
                     F.col('impacto_agua_igv_referencial_s').isNull()).limit(1).count():
            raise ValueError('El impacto económico es nulo para un registro evaluable')
        population = df.filter(F.col('referencia_apta_v7'))
        # Percentiles relativos a la población ESTABLE y EVALUABLE (no sólo casos).
        # La normalización 0–100 es experimental; la sensibilidad se evaluará.
        def pct(c):
            return F.round(F.percent_rank().over(Window.orderBy(F.col(c))) * 100,2)
        population = (population.withColumn('E',pct('impacto_agua_igv_referencial_s'))
                      .withColumn('V',pct('exceso_m3'))
                      .withColumn('P',F.round(100 * F.least(
                          F.col('persistencia_h_medidas') / F.lit(168.0),F.lit(1.0)),2))
                      .withColumn('D',pct('variacion_pct'))
                      .withColumn('C',F.when(F.col('cod_tarifa')=='T05',100.0).otherwise(0.0)))
        population = population.withColumn('ipw_v7',F.round(
            F.col('E')*.30+F.col('V')*.25+F.col('P')*.20+
            F.col('D')*.20+F.col('C')*.05,2))
        if population.filter(F.col('ipw_v7').isNull()).limit(1).count():
            raise ValueError('Puntaje IPW nulo entre los evaluables; revisar origen de datos')
        population = population.withColumn('prioridad_v7',
            F.when(F.col('estado_ipw_v7')!='Candidato con referencia estable',
                   F.lit('Sin anomalía evaluable'))
             .when(F.col('ipw_v7')>=75,'Alta')
             .when(F.col('ipw_v7')>=50,'Media')
             .otherwise('Baja'))
        not_valid = df.filter(~F.col('referencia_apta_v7'))
        for c in ['E','V','P','D','C','ipw_v7']:
            not_valid = not_valid.withColumn(c,F.lit(None).cast('double'))
        not_valid = not_valid.withColumn('prioridad_v7',F.col('estado_ipw_v7'))
        result = population.unionByName(not_valid,allowMissingColumns=True)
        result = result.withColumn('metodologia_v7',
                    F.lit('V7_CORREGIDA_TARIFAS_COMO_TEXTO_NO_OPERATIVA'))
        if result.count() != count:
            raise ValueError('Error de conservación en la salida V7')
        # Verificación matemática del IPW en registros evaluables.
        check = (result.filter(F.col('referencia_apta_v7'))
                 .withColumn('recalc',F.round(F.col('E')*.30+F.col('V')*.25+
                       F.col('P')*.20+F.col('D')*.20+F.col('C')*.05,2)))
        if check.filter(F.abs(F.col('recalc')-F.col('ipw_v7'))>.011).limit(1).count():
            raise ValueError('No coincide la fórmula IPW')
        DETAIL.parent.mkdir(parents=True,exist_ok=True)
        result.coalesce(1).write.mode('overwrite').option('header',True).csv(str(DETAIL))
        (result.groupBy('estado_ipw_v7','prioridad_v7').count()
         .coalesce(1).write.mode('overwrite').option('header',True).csv(str(SUMMARY)))
        print('\n=== WARMIYAKU IPW V7 CORREGIDA — PRUEBA NO OPERATIVA ===')
        print('Suministros conservados:',count)
        print('Conteo por tarifa verificado:', conteo_tarifas)
        print('Candidatos estrictos V6:',result.filter('caso_exploratorio_estricta').count())
        print('Candidatos con referencia estable:',result.filter(
            F.col('estado_ipw_v7')=='Candidato con referencia estable').count())
        print('Distribución (ESTADOS y prioridades):')
        for x in result.groupBy('estado_ipw_v7','prioridad_v7').count().orderBy('estado_ipw_v7','prioridad_v7').collect():
            print(f"  {x['estado_ipw_v7']} / {x['prioridad_v7']}: {x['count']}")
        print('Detalle CSV:',DETAIL)
        print('Resumen CSV:',SUMMARY)
        print('Ni V1-V6 ni app.py ni SQLite ni bases originales han sido modificados.')
        print('V7 CORREGIDA EXPERIMENTAL — NO SON FUGAS CONFIRMADAS NI FACTURACION OFICIAL.')
    finally:
        spark.stop()

if __name__ == '__main__':
    run()
