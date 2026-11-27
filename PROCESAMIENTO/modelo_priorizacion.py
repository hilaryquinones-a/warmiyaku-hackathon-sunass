"""WARMIYAKU | Primera fase del índice de prioridad (IPW).

Este script NO modifica la interfaz, los datos originales ni SQLite.
Lee: DATOS/procesados/ds05_ds06_t03_t04_t05 (Parquet de Spark)
Escribe: DATOS/procesados/ipw_preliminar (Parquet),
         DATOS/validacion/ipw_diagnostico (CSV de Spark).

Regla de comparabilidad:
 - Cada consumo actual es la suma de DIFERENCIAS válidas de intervalos que
   comienzan y terminan dentro del mismo día y duran hasta 4 horas.
 - El consumo esperado se estima para EXACTAMENTE las mismas horas cubiertas,
   con la mediana de m³/hora de días anteriores del mismo suministro.
 - No se imputan lecturas ausentes ni se afirma que sean consumos de 24 horas.

Modelo experimental: no indica fugas confirmadas ni facturación real.
"""
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
ORIGEN = RAIZ / 'DATOS' / 'procesados' / 'ds05_ds06_t03_t04_t05'
SALIDA = RAIZ / 'DATOS' / 'procesados' / 'ipw_preliminar'
DIAGNOSTICO = RAIZ / 'DATOS' / 'validacion' / 'ipw_diagnostico'

# Parámetros EXPLÍCITOS, provisionales, sujetos a pruebas de sensibilidad.
DIAS_ACTUALES = 7
DIAS_HISTORICOS = 28
COBERTURA_DIA_MIN_H = 12.0
DIAS_HIST_MIN = 14
DIAS_ACTUALES_MIN = 5
HORAS_ACTUALES_MIN = 65.0
UMBRAL_DIA_ANOMALO = 1.25
DIAS_PERSISTENCIA_MIN = 2
DESVIACION_MIN_CASO = 20.0

PESOS = {'economico': .30, 'volumen': .25, 'persistencia': .20,
         'desviacion': .20, 't05': .05}


def puntaje(ipw):
    """Interpretación de puntaje experimental; no confundir datos insuficientes."""
    if ipw is None:
        return 'SIN_CLASIFICAR'
    return 'Alta' if ipw >= 75 else 'Media' if ipw >= 50 else 'Baja'


def aporte_pesos(e, v, p, d, t):
    """Indicadores de entrada normalizados a 0-100, salida en 0-100."""
    valores = (e, v, p, d, t)
    if any(x is None or not 0 <= x <= 100 for x in valores):
        raise ValueError('Los cinco puntajes deben estar entre 0 y 100')
    return round(.30*e + .25*v + .20*p + .20*d + .05*t, 4)


def main():
    from pyspark.sql import SparkSession, Window
    from pyspark.sql import functions as F
    if not ORIGEN.exists():
        raise FileNotFoundError(f'No existe {ORIGEN}. Primero integra DS05 + DS06.')
    spark = (SparkSession.builder.master('local[*]')
             .appName('WARMIYAKU_IPW_Primera_Fase')
             .config('spark.sql.session.timeZone', 'America/Lima')
             .config('spark.sql.shuffle.partitions', '8').getOrCreate())
    spark.sparkContext.setLogLevel('ERROR')
    try:
        df = spark.read.parquet(str(ORIGEN))
        necesarias = {'suministro','id_medidor','cod_tarifa','distrito',
                     'fecha_lectura','fecha_anterior','estado_intervalo',
                     'horas_intervalo','consumo_intervalo_m3'}
        faltantes = necesarias - set(df.columns)
        if faltantes:
            raise ValueError('Columnas faltantes: ' + ', '.join(sorted(faltantes)))
        periodo_fin = df.agg(F.max(F.to_date('fecha_lectura')).alias('fin')).first()['fin']
        if periodo_fin is None:
            raise ValueError('DS05 integrada no contiene fechas')
        # Se usa la última fecha COMPLETA anterior al último día que tiene datos.
        fin = F.date_sub(F.lit(periodo_fin.isoformat()), 1)
        inicio_actual = F.date_sub(fin, DIAS_ACTUALES - 1)
        inicio_hist = F.date_sub(inicio_actual, DIAS_HISTORICOS)
        # El rango observado se limita al mismo día y no contabiliza intervalos
        # que cruzan medianoche (para no atribuir horas al día equivocado).
        valido = (df.filter(F.col('estado_intervalo') == 'VALIDO')
                  .filter(F.to_date('fecha_lectura') == F.to_date('fecha_anterior'))
                  .filter((F.col('horas_intervalo') > 0) & (F.col('horas_intervalo') <= 4))
                  .filter((F.col('consumo_intervalo_m3') >= 0) & F.col('consumo_intervalo_m3').isNotNull())
                  .withColumn('dia', F.to_date('fecha_lectura'))
                  .filter((F.col('dia') >= inicio_hist) & (F.col('dia') <= fin)))
        diario = (valido.groupBy('suministro','id_medidor','cod_tarifa','distrito','dia')
                  .agg(F.sum('consumo_intervalo_m3').alias('consumo_m3'),
                       F.sum('horas_intervalo').alias('horas_cubiertas'),
                       F.count('*').alias('intervalos_validos'))
                  .withColumn('tasa_m3_h', F.col('consumo_m3') / F.col('horas_cubiertas'))
                  .filter(F.col('horas_cubiertas') >= COBERTURA_DIA_MIN_H))
        # La referencia histórica SOLO usa días anteriores a la ventana actual.
        historial = diario.filter(F.col('dia') < inicio_actual)
        base = (historial.groupBy('suministro','id_medidor')
                .agg(F.count('*').alias('dias_base'),
                     F.expr('percentile_approx(tasa_m3_h, 0.5, 10000)').alias('tasa_ref_m3_h')))
        # No se utiliza una referencia derivada del mismo episodio actual.
        actual_dia = diario.filter(F.col('dia') >= inicio_actual)
        con_ref = (actual_dia.join(base, ['suministro','id_medidor'], 'left')
                   .withColumn('esperado_m3', F.col('horas_cubiertas') * F.col('tasa_ref_m3_h'))
                   .withColumn('dia_anomalo',
                       (F.col('esperado_m3') > 0) &
                       (F.col('consumo_m3') > F.col('esperado_m3') * UMBRAL_DIA_ANOMALO)))
        # Persistencia: máxima cadena de días calendarios consecutivos con exceso;
        # los días sin lectura rompen la cadena.
        anom = con_ref.filter(F.col('dia_anomalo'))
        por_suministro = Window.partitionBy('suministro','id_medidor').orderBy('dia')
        rachas = (anom.withColumn('consecutivo',
                                  F.datediff('dia', F.lit('1970-01-01')) -
                                  F.row_number().over(por_suministro))
                  .groupBy('suministro','id_medidor','consecutivo').count()
                  .groupBy('suministro','id_medidor')
                  .agg(F.max('count').alias('dias_persistencia')))
        total = (con_ref.groupBy('suministro','id_medidor','cod_tarifa','distrito')
                 .agg(F.count('*').alias('dias_actuales_con_cobertura'),
                      F.sum('horas_cubiertas').alias('horas_actuales_cubiertas'),
                      F.sum('consumo_m3').alias('consumo_actual_m3'),
                      F.sum('esperado_m3').alias('consumo_esperado_m3'),
                      F.max('dias_base').alias('dias_historicos_validos'),
                      F.sum(F.when(F.col('dia_anomalo'), 1).otherwise(0)).alias('dias_con_exceso'))
                 .join(rachas, ['suministro','id_medidor'], 'left')
                 .fillna({'dias_persistencia':0, 'dias_con_exceso':0}))
        # Incluimos incluso medidores sin días elegibles para que no desaparezcan.
        catalogo = df.select('suministro','id_medidor','cod_tarifa','distrito').distinct()
        total = catalogo.join(total,['suministro','id_medidor','cod_tarifa','distrito'],'left')
        suficiente = ((F.col('dias_historicos_validos') >= DIAS_HIST_MIN) &
                      (F.col('dias_actuales_con_cobertura') >= DIAS_ACTUALES_MIN) &
                      (F.col('horas_actuales_cubiertas') >= HORAS_ACTUALES_MIN) &
                      (F.col('consumo_esperado_m3') > 0))
        total = (total.withColumn('datos_suficientes', F.coalesce(suficiente, F.lit(False)))
                 .withColumn('volumen_excedente_m3', F.when(F.col('datos_suficientes'),
                      F.greatest(F.col('consumo_actual_m3')-F.col('consumo_esperado_m3'),F.lit(0.0))))
                 .withColumn('variacion_pct', F.when(F.col('datos_suficientes'),
                      F.round(100*(F.col('consumo_actual_m3')/F.col('consumo_esperado_m3')-1),2))))
        # ECONOMÍA: solo componente de AGUA + IGV, sin saneamiento o cargo fijo
        # por falta de evidencia de prestación de servicio. Proyección ilustrativa,
        # NO equivale a factura ni a sobrecosto total de recibo.
        tarifa_agua = (F.when(F.col('cod_tarifa') == 'T03', F.lit(8.82))
                       .when(F.col('cod_tarifa') == 'T04', F.lit(9.46))
                       .when(F.col('cod_tarifa') == 'T05', F.lit(5.80)))
        total = total.withColumn('impacto_agua_igv_referencial_soles',
                        F.when(F.col('datos_suficientes'),
                               F.round(F.col('volumen_excedente_m3')*tarifa_agua*1.18,2)))
        elegibles = total.filter(F.col('datos_suficientes'))
        # Puntos percentiles entre TODOS los suministros con datos suficientes,
        # no solo aquellos que saldrán seleccionados como casos.
        def porcentaje(campo):
            return F.round(100*F.percent_rank().over(Window.orderBy(F.col(campo).asc())),2)
        puntos = (elegibles.withColumn('E',porcentaje('impacto_agua_igv_referencial_soles'))
                  .withColumn('V',porcentaje('volumen_excedente_m3'))
                  .withColumn('P',F.round(F.least(F.col('dias_persistencia')/F.lit(7.0),F.lit(1.0))*100,2))
                  .withColumn('D',porcentaje('variacion_pct'))
                  .withColumn('C',F.when(F.col('cod_tarifa')=='T05',100.0).otherwise(0.0))
                  .withColumn('puntaje_ipw', F.round(F.col('E')*.30 + F.col('V')*.25 +
                                                  F.col('P')*.20 + F.col('D')*.20 + F.col('C')*.05,2)))
        criterios = ((F.col('volumen_excedente_m3') > 0) &
                     (F.col('variacion_pct') >= DESVIACION_MIN_CASO) &
                     (F.col('dias_persistencia') >= DIAS_PERSISTENCIA_MIN))
        puntos = (puntos.withColumn('es_caso_anomalo',criterios)
                  .withColumn('prioridad', F.when(~criterios,'Sin anomalía evaluable')
                             .when(F.col('puntaje_ipw')>=75,'Alta')
                             .when(F.col('puntaje_ipw')>=50,'Media')
                             .otherwise('Baja')))
        sin_datos = (total.filter(~F.col('datos_suficientes'))
                     .withColumn('prioridad',F.lit('Datos insuficientes'))
                     .withColumn('es_caso_anomalo',F.lit(False))
                     .withColumn('E',F.lit(None).cast('double'))
                     .withColumn('V',F.lit(None).cast('double'))
                     .withColumn('P',F.lit(None).cast('double'))
                     .withColumn('D',F.lit(None).cast('double'))
                     .withColumn('C',F.lit(None).cast('double'))
                     .withColumn('puntaje_ipw',F.lit(None).cast('double')))
        resultado = (puntos.unionByName(sin_datos,allowMissingColumns=True)
                     .withColumn('periodo_inicio',inicio_actual)
                     .withColumn('periodo_fin',fin)
                     .withColumn('metodologia',F.lit('PROVISIONAL: horas observadas comparables; agua+IGV referencial')))
        # Escribe SOLO en carpetas nuevas, nunca modifica outputs anteriores.
        resultado.write.mode('overwrite').parquet(str(SALIDA))
        (resultado.groupBy('prioridad').count().orderBy('prioridad')
          .coalesce(1).write.mode('overwrite').option('header',True).csv(str(DIAGNOSTICO)))
        print('Periodo de comparación:',resultado.select('periodo_inicio','periodo_fin').first(),flush=True)
        print('Suministros procesados:', resultado.count(),flush=True)
        for x in resultado.groupBy('prioridad').count().orderBy('prioridad').collect():
            print(' ',x['prioridad'],':',x['count'],flush=True)
        print('PARQUET:',SALIDA,flush=True)
        print('DIAGNÓSTICO:',DIAGNOSTICO,flush=True)
        print('MODELO IPW PRELIMINAR FINALIZADO. SIN MODIFICAR INTERFAZ.',flush=True)
    finally:
        spark.stop()


if __name__=='__main__':
    main()
